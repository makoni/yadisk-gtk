impl SyncEngine {
    pub async fn sync_directory_once(&self, path: &str) -> Result<usize, EngineError> {
        let list = self
            .call_with_fresh_client(|client| async move { client.list_directory_all(path, LISTING_PAGE_SIZE, None).await })
            .await?;
        for item in &list {
            let input = ItemInput {
                path: item.path.clone(),
                parent_path: parent_path(&item.path),
                name: item.name.clone(),
                item_type: match item.resource_type {
                    ResourceType::File => ItemType::File,
                    ResourceType::Dir => ItemType::Dir,
                },
                size: item.size.map(|v| v as i64),
                modified: parse_modified(item.modified.as_deref())?,
                hash: item.md5.clone(),
                resource_id: item.resource_id.clone(),
                last_synced_hash: None,
                last_synced_modified: None,
            };
            let record = self.index.upsert_item(&input).await?;

            // For files, default to cloud-only unless already cached/pinned.
            if input.item_type == ItemType::File && self.index.get_state(record.id).await?.is_none()
            {
                self.index
                    .set_state(record.id, FileState::CloudOnly, false, None)
                    .await?;
            }
        }

        Ok(list.len())
    }

    pub async fn sync_directory_incremental(&self, path: &str) -> Result<SyncDelta, EngineError> {
        // Until a local rename reaches the server the listing still has the old
        // paths, and applying it would undo the rename locally.
        let epoch = self.structure_epoch.load(Ordering::SeqCst);
        if self.index.has_pending_move().await? {
            // The caller learns from this whether the network is there.
            self.call_with_fresh_client(|client| async move { client.get_disk_info().await })
                .await?;
            return Ok(SyncDelta::default());
        }
        let listing_started = Instant::now();
        let remote_items = self.collect_remote_tree(path).await?;
        let _structure = self.structure_lock.lock().await;
        if self.structure_epoch.load(Ordering::SeqCst) != epoch
            || self.is_move_running()
            || self.index.has_pending_move().await?
        {
            return Ok(SyncDelta::default());
        }
        let mut with_state = HashSet::new();
        let mut local_items = Vec::new();
        for entry in self.index.list_tree(path).await? {
            if entry.state.is_some() {
                with_state.insert(entry.item.id);
            }
            local_items.push(entry.item);
        }
        let local_by_path: HashMap<String, _> = local_items
            .iter()
            .map(|item| (item.path.clone(), item.clone()))
            .collect();
        let local_by_resource_id: HashMap<String, _> = local_items
            .iter()
            .filter_map(|item| item.resource_id.clone().map(|rid| (rid, item.clone())))
            .collect();
        let remote_paths: HashSet<String> = remote_items.iter().map(|r| r.path.clone()).collect();
        let remote_resource_ids: HashSet<String> = remote_items
            .iter()
            .filter_map(|r| r.resource_id.clone())
            .collect();

        let mut delta = SyncDelta::default();
        let mut moves = self
            .begin_remote_moves(&remote_items, &local_by_resource_id, listing_started)
            .await?;
        let moved_away: HashSet<String> =
            moves.values().map(|moved| moved.from.path.clone()).collect();
        let moved_folders: Vec<(String, String)> = moves
            .iter()
            .filter(|(_, moved)| moved.from.item_type == ItemType::Dir)
            .map(|(to, moved)| (moved.from.path.clone(), to.clone()))
            .collect();

        for item in &remote_items {
            let moved = moves.remove(&item.path);
            let previous = item
                .resource_id
                .as_ref()
                .and_then(|resource_id| local_by_resource_id.get(resource_id));
            if moved.is_none()
                && (self.changed_since(&item.path, listing_started)
                    || previous.is_some_and(|previous| previous.path != item.path))
            {
                continue;
            }
            let previous_by_path = path_variants(&item.path)
                .into_iter()
                .find_map(|candidate| local_by_path.get(&candidate).cloned());
            let input = ItemInput {
                path: item.path.clone(),
                parent_path: parent_path(&item.path),
                name: item.name.clone(),
                item_type: match item.resource_type {
                    ResourceType::File => ItemType::File,
                    ResourceType::Dir => ItemType::Dir,
                },
                size: item.size.map(|v| v as i64),
                modified: parse_modified(item.modified.as_deref())?,
                hash: item.md5.clone(),
                resource_id: item.resource_id.clone(),
                last_synced_hash: None,
                last_synced_modified: None,
            };
            let unchanged = local_by_path
                .get(&item.path)
                .filter(|known| describes_same_item(known, &input));
            let mut record = match unchanged {
                Some(known) => known.clone(),
                None => {
                    delta.changed += 1;
                    self.index.upsert_remote_item(&input).await?
                }
            };
            delta.indexed += 1;

            if let Some(RemoteMove {
                from: previous,
                state,
                content,
            }) = moved
            {
                let replaces_unsynced = input.item_type == ItemType::File
                    && !moved_away.contains(&item.path)
                    && self
                        .index
                        .get_state(record.id)
                        .await?
                        .is_some_and(|state| state.dirty);
                if replaces_unsynced {
                    // The edit stays where it is. Its upload finds out that the
                    // cloud has another version and keeps both.
                    if let Some(state) = state {
                        self.keep_replaced_content(&item.path, &content, state.dirty)
                            .await?;
                    }
                    self.enqueue_upload(&item.path).await?;
                } else if let Some(mut prev_state) = state {
                    // Without its content at the new path a cached file would be
                    // recreated empty and then uploaded over the remote one.
                    if input.item_type == ItemType::File
                        && !self.place_moved_content(&content, &item.path).await
                        && matches!(prev_state.state, FileState::Cached)
                    {
                        prev_state.state = FileState::CloudOnly;
                    } else {
                        self.index
                            .set_synced_version(
                                record.id,
                                previous.last_synced_hash.as_deref(),
                                previous.last_synced_modified,
                            )
                            .await?;
                        record.last_synced_hash = previous.last_synced_hash.clone();
                    }
                    self.index
                        .set_state_with_meta(
                            record.id,
                            prev_state.state,
                            prev_state.pinned,
                            prev_state.last_error.as_deref(),
                            StateMeta {
                                retry_at: prev_state.retry_at,
                                last_success_at: prev_state.last_success_at,
                                last_error_at: prev_state.last_error_at,
                                last_accessed: prev_state.last_accessed,
                                dirty: prev_state.dirty,
                            },
                        )
                        .await?;
                } else if input.item_type == ItemType::File {
                    self.index
                        .set_state(record.id, FileState::CloudOnly, false, None)
                        .await?;
                }
                // Another item may have taken the old path.
                if !remote_paths.contains(&previous.path) {
                    self.index.delete_item_by_path(&previous.path).await?;
                }
                if input.item_type == ItemType::File
                    && let Some(state) = self.index.get_state(record.id).await?
                {
                    if state.dirty {
                        self.enqueue_upload(&item.path).await?;
                    } else if matches!(state.state, FileState::Syncing) {
                        self.enqueue_download(&item.path).await?;
                    }
                }
                delta.deleted += 1;
            } else if input.item_type == ItemType::File
                && !with_state.contains(&record.id)
                && self.index.get_state(record.id).await?.is_none()
            {
                self.index
                    .set_state(record.id, FileState::CloudOnly, false, None)
                    .await?;
            }

            if input.item_type == ItemType::File {
                let is_new_version = previous_by_path
                    .as_ref()
                    .is_some_and(|previous| previous.hash != input.hash);
                let remote_changed = match (&record.last_synced_hash, &input.hash) {
                    (Some(synced), Some(remote)) => synced != remote,
                    _ => previous_by_path.is_some_and(|previous| {
                        if previous.hash.is_some() && input.hash.is_some() {
                            previous.hash != input.hash
                        } else {
                            previous.modified != input.modified || previous.size != input.size
                        }
                    }),
                };
                if remote_changed
                    && let Some(state) = self.index.get_state(record.id).await?
                    && !state.dirty
                    && (matches!(state.state, FileState::Cached)
                        || matches!(state.state, FileState::Error) && is_new_version)
                {
                    self.enqueue_download(&item.path).await?;
                    delta.enqueued_downloads += 1;
                }
            }
        }
        self.finished_ops
            .lock()
            .expect("finished ops mutex poisoned")
            .retain(|_, finished| *finished >= listing_started);

        let mut gone = Vec::new();
        let mut needed_folders = HashSet::new();
        let mut busy_folders = HashSet::new();
        for old in &local_items {
            if path_variants(&old.path)
                .iter()
                .any(|v| remote_paths.contains(v))
            {
                continue;
            }
            if let Some(resource_id) = &old.resource_id
                && remote_resource_ids.contains(resource_id)
            {
                continue;
            }
            if self.changed_since(&old.path, listing_started) {
                busy_folders.extend(ancestors(&old.path));
                continue;
            }
            // Dropping an item makes the daemon trash its local copy, so keep
            // everything whose content has not reached the cloud yet.
            if let Some(state) = self.index.get_state(old.id).await? {
                let never_seen_remotely =
                    old.resource_id.is_none() && !matches!(state.state, FileState::CloudOnly);
                let has_local_changes = old.item_type == ItemType::File && state.dirty;
                if never_seen_remotely || has_local_changes {
                    if !self
                        .follow_moved_folder(&old.path, &moved_folders, &remote_paths)
                        .await?
                    {
                        needed_folders.extend(ancestors(&old.path));
                    }
                    continue;
                }
            }
            gone.push(&old.path);
        }
        for path in gone {
            if !needed_folders.contains(path) && !busy_folders.contains(path) {
                self.index.delete_item_by_path(path).await?;
                delta.deleted += 1;
            }
        }
        // Deleted in the cloud, but there are changes inside to be uploaded.
        for folder in needed_folders {
            if folder.len() > path.trim_end_matches('/').len()
                && !path_variants(&folder)
                    .iter()
                    .any(|folder| remote_paths.contains(folder))
                && !self.index.has_op(OperationKind::Mkdir, &folder).await?
                && !self.changed_since(&folder, listing_started)
            {
                self.enqueue_mkdir(&folder).await?;
            }
        }

        let pinned_cloud = self
            .index
            .list_pinned_cloud_only_paths_by_prefix(path)
            .await?;
        for path in pinned_cloud {
            self.enqueue_download(&path).await?;
            delta.enqueued_downloads += 1;
        }

        Ok(delta)
    }

    /// Downloads and keeps the content until the user removes it.
    pub async fn keep_offline(&self, path: &str) -> Result<(), EngineError> {
        self.pin_path(path, true).await?;
        let is_cached_file = self
            .index
            .get_tree_entry(path)
            .await?
            .is_some_and(|entry| {
                entry.item.item_type == ItemType::File && entry.state == Some(FileState::Cached)
            });
        if !is_cached_file {
            self.enqueue_download(path).await?;
        }
        Ok(())
    }

    pub async fn enqueue_download(&self, path: &str) -> Result<i64, EngineError> {
        let item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;
        // Unsynced local content must reach the cloud first. The upload also
        // fetches the remote version if that has changed.
        if self
            .index
            .get_state(item.id)
            .await?
            .is_some_and(|state| state.dirty)
        {
            return match item.item_type {
                ItemType::File => self.enqueue_upload(path).await,
                ItemType::Dir => self.enqueue_mkdir(path).await,
            };
        }
        self.index
            .set_state(item.id, FileState::Syncing, None, None)
            .await?;
        Ok(self
            .index
            .enqueue_op(&Operation {
                kind: OperationKind::Download,
                path: path.to_string(),
                payload: None,
                attempt: 0,
                retry_at: None,
                priority: 50,
            })
            .await?)
    }

    pub async fn enqueue_upload(&self, path: &str) -> Result<i64, EngineError> {
        let item = if let Some(item) = self.index.get_item_by_path(path).await? {
            item
        } else {
            let local = cache_path_for(&self.cache_root, path)?;
            let meta = tokio::fs::metadata(&local)
                .await
                .map_err(|_| EngineError::MissingItem(path.to_string()))?;
            if meta.is_dir() {
                return self.enqueue_mkdir(path).await;
            }
            self.index
                .upsert_item(&ItemInput {
                    path: path.to_string(),
                    parent_path: parent_path(path),
                    name: path.split('/').next_back().unwrap_or(path).to_string(),
                    item_type: ItemType::File,
                    size: Some(meta.len() as i64),
                    modified: None,
                    hash: None,
                    resource_id: None,
                    last_synced_hash: None,
                    last_synced_modified: None,
                })
                .await?
        };
        self.index
            .delete_queued_op(OperationKind::Download, path)
            .await?;
        self.index
            .set_state_with_meta(
                item.id,
                FileState::Syncing,
                None,
                None,
                StateMeta {
                    dirty: true,
                    ..StateMeta::default()
                },
            )
            .await?;
        Ok(self
            .index
            .enqueue_op(&Operation {
                kind: OperationKind::Upload,
                path: path.to_string(),
                payload: None,
                attempt: 0,
                retry_at: None,
                priority: 50,
            })
            .await?)
    }

    pub async fn enqueue_mkdir(&self, path: &str) -> Result<i64, EngineError> {
        let item = if let Some(item) = self.index.get_item_by_path(path).await? {
            item
        } else {
            self.index
                .upsert_item(&ItemInput {
                    path: path.to_string(),
                    parent_path: parent_path(path),
                    name: path.split('/').next_back().unwrap_or(path).to_string(),
                    item_type: ItemType::Dir,
                    size: None,
                    modified: None,
                    hash: None,
                    resource_id: None,
                    last_synced_hash: None,
                    last_synced_modified: None,
                })
                .await?
        };
        self.index
            .set_state_with_meta(
                item.id,
                FileState::Syncing,
                None,
                None,
                StateMeta {
                    dirty: true,
                    ..StateMeta::default()
                },
            )
            .await?;
        Ok(self
            .index
            .enqueue_op(&Operation {
                kind: OperationKind::Mkdir,
                path: path.to_string(),
                payload: None,
                attempt: 0,
                retry_at: None,
                priority: 55,
            })
            .await?)
    }

    pub async fn enqueue_delete(&self, path: &str) -> Result<i64, EngineError> {
        let _structure = self.quiesce_paths(&[path]).await;
        self.enqueue_delete_locked(path).await
    }

    /// Stops workers from touching `paths`: related operations stop waiting for
    /// the network and go back to the queue. No new operation starts while the
    /// returned guard is alive.
    pub(crate) async fn quiesce_paths(&self, paths: &[&str]) -> AsyncMutexGuard<'_, ()> {
        self.quiescing.fetch_add(1, Ordering::SeqCst);
        let _quiescing = Quiescing(&self.quiescing);
        loop {
            let guard = self.structure_lock.lock().await;
            if !self.is_op_running_for(paths) {
                return guard;
            }
            self.running_ops
                .lock()
                .expect("running ops mutex poisoned")
                .iter()
                .filter(|op| {
                    op.paths
                        .iter()
                        .any(|running| paths.iter().any(|path| paths_overlap(running, path)))
                })
                .for_each(|op| op.interrupt.cancel());
            // A running operation may need the lock to finish.
            drop(guard);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn is_op_running_for(&self, paths: &[&str]) -> bool {
        self.running_ops
            .lock()
            .expect("running ops mutex poisoned")
            .iter()
            .flat_map(|op| &op.paths)
            .any(|running| paths.iter().any(|path| paths_overlap(running, path)))
    }

    fn changed_since(&self, path: &str, moment: Instant) -> bool {
        if self.is_op_running_for(&[path]) {
            return true;
        }
        let finished = self
            .finished_ops
            .lock()
            .expect("finished ops mutex poisoned");
        path_variants(path)
            .iter()
            .any(|path| finished.get(path).is_some_and(|at| *at >= moment))
    }

    fn is_move_running(&self) -> bool {
        self.running_ops
            .lock()
            .expect("running ops mutex poisoned")
            .iter()
            .any(|op| op.is_move)
    }

    /// Takes the next operation that does not interfere with the running ones.
    /// Must be called under `structure_lock`.
    async fn start_next_op(
        &self,
    ) -> Result<Option<(Operation, CancellationToken, RunningOpGuard<'_>)>, EngineError> {
        if self.is_move_running() || self.quiescing.load(Ordering::SeqCst) > 0 {
            return Ok(None);
        }
        let running: Vec<String> = self
            .running_ops
            .lock()
            .expect("running ops mutex poisoned")
            .iter()
            .flat_map(|op| op.paths.clone())
            .collect();
        let delayed_deletes = self.index.list_delayed_deletes().await?;
        // Later operations use the paths left by a move, so nothing may overtake it.
        let mut move_waits = false;
        let op = self
            .index
            .dequeue_op_where(|op| {
                if move_waits {
                    return false;
                }
                let overlaps = |others: &[String], path: &str| {
                    others.iter().any(|other| paths_overlap(other, path))
                };
                if op.kind == OperationKind::Move {
                    let waits_for_delete = move_payload(op).is_some_and(|payload| {
                        overlaps(&delayed_deletes, &payload.from)
                            || overlaps(&delayed_deletes, &payload.path)
                    });
                    move_waits = !running.is_empty() || waits_for_delete;
                    return !move_waits;
                }
                !overlaps(&running, &op.path)
                    && (op.kind == OperationKind::Delete || !overlaps(&delayed_deletes, &op.path))
            })
            .await?;
        let Some(op) = op else {
            return Ok(None);
        };
        let mut paths = vec![op.path.clone()];
        if let Some(payload) = move_payload(&op) {
            paths = vec![payload.from, payload.path];
        }
        let interrupt = CancellationToken::new();
        let id = self.next_running_id.fetch_add(1, Ordering::Relaxed);
        self.running_ops
            .lock()
            .expect("running ops mutex poisoned")
            .push(RunningOp {
                id,
                is_move: op.kind == OperationKind::Move,
                paths,
                interrupt: interrupt.clone(),
            });
        Ok(Some((op, interrupt, RunningOpGuard { engine: self, id })))
    }

    /// Prepares the queue left by the previous run. Must be called before the
    /// first operation starts.
    pub async fn recover_after_restart(&self) -> Result<(), EngineError> {
        let interrupted = self.index.reset_interrupted_ops().await?;
        if interrupted > 0 {
            eprintln!("[yadiskd] resuming {interrupted} interrupted operations");
        }
        self.requeue_orphaned_work().await
    }

    /// Queues work again for paths that were left unfinished without any queued
    /// operation, for example when a transfer was cancelled during shutdown.
    pub async fn requeue_orphaned_work(&self) -> Result<(), EngineError> {
        let _structure = self.structure_lock.lock().await;
        for path in self.index.list_orphaned_paths().await? {
            let Some(item) = self.index.get_item_by_path(&path).await? else {
                continue;
            };
            let Some(state) = self.index.get_state(item.id).await? else {
                continue;
            };
            if !state.dirty && item.last_synced_hash.is_some() {
                // An older version is there, so the file was being updated.
                self.enqueue_download(&path).await?;
            } else if !state.dirty {
                self.index
                    .set_state(item.id, FileState::CloudOnly, state.pinned, None)
                    .await?;
            } else if item.item_type == ItemType::Dir {
                self.enqueue_mkdir(&path).await?;
            } else if tokio::fs::try_exists(cache_path_for(&self.cache_root, &path)?).await? {
                self.enqueue_upload(&path).await?;
            }
        }
        Ok(())
    }

    /// Runs delayed operations without waiting for their next attempt.
    pub async fn retry_delayed_now(&self) -> Result<(), EngineError> {
        Ok(self.index.clear_retry_delays().await?)
    }

    fn cancel_transfers_overlapping(&self, paths: &[&str]) {
        self.active_transfers
            .lock()
            .expect("transfer mutex poisoned")
            .iter()
            .filter(|(running, _)| paths.iter().any(|path| paths_overlap(running, path)))
            .for_each(|(_, token)| token.cancel());
    }

    async fn enqueue_delete_locked(&self, path: &str) -> Result<i64, EngineError> {
        self.index.delete_ops_for_path(path).await?;
        self.cancel_transfers_overlapping(&[path]);
        // Nothing below may be uploaded any more.
        for entry in self.index.list_tree(path).await? {
            if paths_overlap(&entry.item.path, path) && !path_variants(path).contains(&entry.item.path)
            {
                self.index.delete_ops_for_path(&entry.item.path).await?;
                if entry.dirty || entry.item.resource_id.is_none() {
                    self.index.delete_item_by_path(&entry.item.path).await?;
                }
            }
        }
        if let Some(item) = self.index.get_item_by_path(path).await? {
            self.index
                .set_state(item.id, FileState::Syncing, None, None)
                .await?;
        }
        Ok(self
            .index
            .enqueue_op(&Operation {
                kind: OperationKind::Delete,
                path: path.to_string(),
                payload: None,
                attempt: 0,
                retry_at: None,
                priority: 60,
            })
            .await?)
    }

    pub async fn enqueue_move(
        &self,
        from: &str,
        to: &str,
        action: &str,
    ) -> Result<i64, EngineError> {
        let payload = serde_json::to_string(&MovePayload {
            from: from.to_string(),
            path: to.to_string(),
            overwrite: true,
            action: action.to_string(),
            index_relocated: false,
        })
        .map_err(|_| EngineError::OperationFailed)?;
        Ok(self
            .index
            .enqueue_op(&Operation {
                kind: OperationKind::Move,
                path: to.to_string(),
                payload: Some(payload),
                attempt: 0,
                retry_at: None,
                priority: 60,
            })
            .await?)
    }

    pub async fn ingest_local_event(&self, event: LocalEvent) -> Result<i64, EngineError> {
        match event {
            LocalEvent::Upload { path } => {
                let _structure = self.quiesce_paths(&[&path]).await;
                self.enqueue_upload(&path).await
            }
            LocalEvent::Mkdir { path } => self.enqueue_mkdir(&path).await,
            LocalEvent::Delete { path } => self.enqueue_delete(&path).await,
            LocalEvent::Move { from, to } => self.ingest_local_move(&from, &to).await,
            LocalEvent::Rescan => Ok(0),
        }
    }

    /// Applies a rename that already happened on disk. The index follows at once,
    /// otherwise the daemon would recreate the old path; the server follows
    /// through the queue.
    async fn ingest_local_move(&self, from: &str, to: &str) -> Result<i64, EngineError> {
        let _structure = self.quiesce_paths(&[from, to]).await;
        self.ingest_local_move_locked(from, to).await
    }

    async fn ingest_local_move_locked(&self, from: &str, to: &str) -> Result<i64, EngineError> {
        let Some(source) = self.index.get_item_by_path(from).await? else {
            return self.enqueue_upload(to).await;
        };
        let source_state = self.index.get_state(source.id).await?;
        let has_content = source_state
            .as_ref()
            .is_some_and(|state| state.dirty || matches!(state.state, FileState::Cached));

        // Saving through a temporary file: the target keeps its identity and
        // sync baseline and simply gets new content.
        if source.item_type == ItemType::File
            && has_content
            && let Some(target) = self.index.get_item_by_path(to).await?
            && target.item_type == ItemType::File
        {
            // The user replaces the version that is in the cloud now, although it
            // was not downloaded.
            let target_state = self.index.get_state(target.id).await?;
            if target.last_synced_hash.is_none()
                && target.hash.is_some()
                && !target_state.is_some_and(|state| state.dirty)
            {
                self.index
                    .set_synced_version(target.id, target.hash.as_deref(), target.modified)
                    .await?;
            }
            self.enqueue_delete_locked(from).await?;
            return self.enqueue_upload(to).await;
        }

        let creation = match source.item_type {
            ItemType::File => OperationKind::Upload,
            ItemType::Dir => OperationKind::Mkdir,
        };
        let known_remotely = source.resource_id.is_some()
            || source.last_synced_hash.is_some()
            || source.last_synced_modified.is_some();
        let never_uploaded = !known_remotely
            && (self.index.has_op(creation, from).await?
                || source.item_type == ItemType::File
                    && source_state.as_ref().is_some_and(|state| state.dirty));

        // Whatever else has this name in the cloud is not known here yet.
        let overwrite = self
            .index
            .get_item_by_path(to)
            .await?
            .is_some_and(|target| target.resource_id.is_some() || target.last_synced_hash.is_some());
        if never_uploaded && source.item_type == ItemType::Dir {
            self.redirect_queued_moves(from, to).await?;
        }
        self.index.relocate_tree(from, to).await?;
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);

        let mut op_id = 0;
        if !never_uploaded {
            let payload = serde_json::to_string(&MovePayload {
                from: from.to_string(),
                path: to.to_string(),
                overwrite,
                action: default_move_action(),
                index_relocated: true,
            })
            .map_err(|_| EngineError::OperationFailed)?;
            op_id = self
                .index
                .enqueue_move_op(&Operation {
                    kind: OperationKind::Move,
                    path: to.to_string(),
                    payload: Some(payload),
                    attempt: 0,
                    retry_at: None,
                    priority: 60,
                })
                .await?;
        }
        // Uploads interrupted above are no longer queued.
        for item in self.index.list_items_by_prefix(to).await? {
            if item.item_type == ItemType::File
                && self
                    .index
                    .get_state(item.id)
                    .await?
                    .is_some_and(|state| state.dirty)
            {
                op_id = self.enqueue_upload(&item.path).await?;
            }
        }
        Ok(op_id)
    }

    /// Moves something that is only here along with its folder, which has got
    /// another name in the cloud. Returns whether that was possible.
    async fn follow_moved_folder(
        &self,
        path: &str,
        moved_folders: &[(String, String)],
        remote_paths: &HashSet<String>,
    ) -> Result<bool, EngineError> {
        let below = |from: &str| {
            path.strip_prefix(from)
                .filter(|rest| rest.starts_with('/'))
                .map(str::to_string)
        };
        let Some((rest, to)) = moved_folders
            .iter()
            .filter_map(|(from, to)| Some((below(from)?, to)))
            .min_by_key(|(rest, _)| rest.len())
        else {
            return Ok(false);
        };
        if self.index.get_item_by_path(path).await?.is_none() {
            // Went along with a folder above it.
            return Ok(true);
        }
        let to = format!("{to}{rest}");
        if remote_paths.contains(&to) || self.index.get_item_by_path(&to).await?.is_some() {
            return Ok(false);
        }
        self.relocate_cache(path, &to).await;
        self.index.relocate_tree(path, &to).await?;
        Ok(true)
    }

    /// Finds items that have another path in the cloud. Content whose old path
    /// is taken by another item is set aside, because two items may have swapped
    /// their names.
    async fn begin_remote_moves(
        &self,
        remote_items: &[Resource],
        local_by_resource_id: &HashMap<String, ItemRecord>,
        listing_started: Instant,
    ) -> Result<HashMap<String, RemoteMove>, EngineError> {
        let remote_paths: HashSet<&str> = remote_items.iter().map(|r| r.path.as_str()).collect();
        let mut moves = HashMap::new();
        for item in remote_items {
            let Some(from) = item
                .resource_id
                .as_ref()
                .and_then(|resource_id| local_by_resource_id.get(resource_id))
                .filter(|from| from.path != item.path)
            else {
                continue;
            };
            if self.changed_since(&item.path, listing_started)
                || self.changed_since(&from.path, listing_started)
            {
                continue;
            }
            let state = self.index.get_state(from.id).await?;
            let mut content = cache_path_for(&self.cache_root, &from.path)?;
            if from.item_type == ItemType::File && remote_paths.contains(from.path.as_str()) {
                let aside = self
                    .cache_root
                    .join(format!("{PARTIAL_COPY_PREFIX}moved-{}", from.id));
                match tokio::fs::rename(&content, &aside).await {
                    Err(err) if err.kind() != std::io::ErrorKind::NotFound => return Err(err.into()),
                    _ => content = aside,
                }
            }
            self.index.delete_ops_for_path(&from.path).await?;
            moves.insert(
                item.path.clone(),
                RemoteMove {
                    from: from.clone(),
                    state,
                    content,
                },
            );
        }
        Ok(moves)
    }

    /// Returns whether the content is available at the new path.
    async fn place_moved_content(&self, content: &std::path::Path, path: &str) -> bool {
        let Ok(target) = cache_path_for(&self.cache_root, path) else {
            return false;
        };
        if let Some(parent) = target.parent() {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        if tokio::fs::rename(content, &target).await.is_ok() {
            return true;
        }
        // What is there belongs to the item that was replaced.
        let _ = tokio::fs::remove_file(&target).await;
        false
    }

    /// The path of a moved file is taken by a local edit.
    async fn keep_replaced_content(
        &self,
        path: &str,
        content: &std::path::Path,
        is_unsynced: bool,
    ) -> Result<(), EngineError> {
        if !is_unsynced {
            let _ = tokio::fs::remove_file(content).await;
            return Ok(());
        }
        let copy = conflict_path(path, now_unix());
        if self.place_moved_content(content, &copy).await {
            self.enqueue_upload(&copy).await?;
        }
        Ok(())
    }

    /// Moves a cached copy along with its item. Returns whether the content is
    /// available at the new path.
    async fn relocate_cache(&self, from: &str, to: &str) -> bool {
        let (Ok(source), Ok(target)) = (
            cache_path_for(&self.cache_root, from),
            cache_path_for(&self.cache_root, to),
        ) else {
            return false;
        };
        if let Some(parent) = target.parent()
            && tokio::fs::create_dir_all(parent).await.is_err()
        {
            return false;
        }
        tokio::fs::rename(&source, &target).await.is_ok()
    }

    pub async fn pin_path(&self, path: &str, pinned: bool) -> Result<(), EngineError> {
        let item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;
        let mut targets = vec![item];
        if targets[0].item_type == ItemType::Dir {
            for descendant in self.index.list_items_by_prefix(path).await? {
                if descendant.id != targets[0].id {
                    targets.push(descendant);
                }
            }
        }
        let states: HashMap<_, _> = self
            .index
            .list_states_by_prefix(path)
            .await?
            .into_iter()
            .collect();
        for target in targets {
            if state_for_path_variant(&states, &target.path).is_some() {
                self.index.set_pinned(target.id, pinned).await?;
            } else {
                self.index
                    .set_state(target.id, FileState::CloudOnly, pinned, None)
                    .await?;
            }
        }
        Ok(())
    }

    pub async fn evict_path(&self, path: &str) -> Result<(), EngineError> {
        // Checked first, because `quiesce_paths` interrupts running uploads.
        let unsynced = |entries: &[TreeEntry]| {
            entries
                .iter()
                .find(|entry| entry.dirty)
                .map(|entry| EngineError::UnsyncedChanges {
                    path: entry.item.path.clone(),
                })
        };
        if let Some(err) = unsynced(&self.index.list_tree(path).await?) {
            return Err(err);
        }
        let _structure = self.quiesce_paths(&[path]).await;
        if self.index.get_tree_entry(path).await?.is_none() {
            return Err(EngineError::MissingItem(path.to_string()));
        }
        let targets = self.index.list_tree(path).await?;
        if let Some(err) = unsynced(&targets) {
            // Changed a moment ago, and the upload may have been interrupted.
            for entry in targets.iter().filter(|entry| entry.dirty) {
                if entry.item.item_type == ItemType::File {
                    self.enqueue_upload(&entry.item.path).await?;
                }
            }
            return Err(err);
        }
        for TreeEntry { item, .. } in targets {
            self.index
                .delete_queued_op(OperationKind::Download, &item.path)
                .await?;
            self.index
                .set_state(item.id, FileState::CloudOnly, false, None)
                .await?;
            if item.item_type == ItemType::File {
                self.index.set_synced_version(item.id, None, None).await?;
            }
        }
        let cache_path = cache_path_for(&self.cache_root, path)?;
        if let Ok(meta) = tokio::fs::metadata(&cache_path).await {
            if meta.is_dir() {
                let _ = tokio::fs::remove_dir_all(&cache_path).await;
            } else {
                let _ = tokio::fs::remove_file(&cache_path).await;
            }
        }
        Ok(())
    }

    /// Path, error and time of the next attempt of everything that has failed.
    pub async fn list_problems(
        &self,
    ) -> Result<Vec<(String, Option<String>, Option<i64>)>, EngineError> {
        Ok(self.index.list_problems().await?)
    }

    /// Repeats what has failed. In a folder nothing else is downloaded.
    pub async fn retry_path(&self, path: &str) -> Result<(), EngineError> {
        let item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;
        if item.item_type == ItemType::File {
            self.enqueue_download(path).await?;
            return Ok(());
        }
        let mut is_repeated = false;
        for entry in self.index.list_tree(path).await? {
            let is_file = entry.item.item_type == ItemType::File;
            if entry.state == Some(FileState::Error) && (is_file || entry.dirty) {
                self.enqueue_download(&entry.item.path).await?;
                is_repeated = true;
            }
        }
        let has_failed = self
            .index
            .get_state(item.id)
            .await?
            .is_some_and(|state| state.state == FileState::Error);
        if has_failed && !is_repeated {
            self.enqueue_download(path).await?;
        }
        Ok(())
    }

    /// Tells whether the cache removes content that is not kept offline. Returns
    /// whether this has changed, and with it the states shown to the user.
    pub fn set_evicts_cache(&self, evicts: bool) -> bool {
        self.evicts_cache.swap(evicts, Ordering::SeqCst) != evicts
    }

    fn display_state_of_file(&self, state: FileState, pinned: bool) -> PathDisplayState {
        match PathDisplayState::from_file_state(state) {
            PathDisplayState::Cached if !pinned && self.evicts_cache.load(Ordering::SeqCst) => {
                PathDisplayState::Temporary
            }
            state => state,
        }
    }

    /// States as shown to the user. The state of a folder follows from the files
    /// below it.
    pub async fn display_states(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, PathDisplayState)>, EngineError> {
        const CLOUD: u8 = 1;
        const CACHED: u8 = 2;
        const SYNCING: u8 = 4;
        const ERROR: u8 = 8;
        const TEMPORARY: u8 = 16;
        let tree = self.index.list_tree(prefix).await?;
        let mut below: HashMap<&str, u8> = HashMap::new();
        for entry in &tree {
            if entry.item.item_type != ItemType::File {
                continue;
            }
            let own = entry.state.clone().unwrap_or(FileState::CloudOnly);
            let flag = match self.display_state_of_file(own, entry.pinned) {
                PathDisplayState::CloudOnly => CLOUD,
                PathDisplayState::Cached | PathDisplayState::Partial => CACHED,
                PathDisplayState::Temporary => TEMPORARY,
                PathDisplayState::Syncing => SYNCING,
                PathDisplayState::Error => ERROR,
            };
            let mut path = entry.item.path.as_str();
            while let Some((parent, _)) = path.rsplit_once('/') {
                let flags = below.entry(parent).or_default();
                if *flags & flag != 0 {
                    // The folders above have it as well.
                    break;
                }
                *flags |= flag;
                path = parent;
            }
        }
        let states = tree.iter().map(|entry| {
            let path = entry.item.path.trim_end_matches('/');
            let flags = below.get(path).copied().unwrap_or(0);
            let state = if flags & ERROR != 0 {
                PathDisplayState::Error
            } else if flags & SYNCING != 0 {
                PathDisplayState::Syncing
            } else if flags == CACHED {
                PathDisplayState::Cached
            } else if flags == TEMPORARY {
                PathDisplayState::Temporary
            } else if flags == CLOUD {
                PathDisplayState::CloudOnly
            } else if flags != 0 {
                PathDisplayState::Partial
            } else {
                let own = entry.state.clone().unwrap_or(FileState::CloudOnly);
                if entry.item.item_type == ItemType::File {
                    self.display_state_of_file(own, entry.pinned)
                } else {
                    PathDisplayState::from_file_state(own)
                }
            };
            (entry.item.path.clone(), state)
        });
        Ok(states.collect())
    }

    pub async fn state_for_path(
        &self,
        path: &str,
    ) -> Result<Option<PathDisplayState>, EngineError> {
        let Some(item) = self.index.get_item_by_path(path).await? else {
            return Ok(None);
        };
        if item.item_type == ItemType::File {
            return Ok(Some(match self.index.get_state(item.id).await? {
                Some(state) => self.display_state_of_file(state.state, state.pinned),
                None => PathDisplayState::CloudOnly,
            }));
        }

        let states = self.display_states(path).await?;
        Ok(states
            .into_iter()
            .find(|(found, _)| *found == item.path)
            .map(|(_, state)| state))
    }

    /// Whether the file exists in the cloud with some content and has no local
    /// changes waiting for upload.
    pub async fn is_unmodified_remote_file(&self, path: &str) -> Result<bool, EngineError> {
        let Some(item) = self.index.get_item_by_path(path).await? else {
            return Ok(false);
        };
        let dirty = self
            .index
            .get_state(item.id)
            .await?
            .is_some_and(|state| state.dirty);
        Ok(!dirty && item.resource_id.is_some() && item.size.unwrap_or(0) > 0)
    }

    /// Whether the folder exists in the cloud and is not about to be deleted.
    pub async fn is_known_remote_dir(&self, path: &str) -> Result<bool, EngineError> {
        let Some(item) = self.index.get_item_by_path(path).await? else {
            return Ok(false);
        };
        let dirty = self
            .index
            .get_state(item.id)
            .await?
            .is_some_and(|state| state.dirty);
        Ok(item.item_type == ItemType::Dir
            && item.resource_id.is_some()
            && !dirty
            && !self.index.has_op(OperationKind::Delete, path).await?)
    }

    /// See [`IndexStore::flush`].
    pub async fn flush_index(&self) -> Result<(), EngineError> {
        Ok(self.index.flush().await?)
    }

    /// See [`IndexStore::changes`].
    pub fn index_changes(&self) -> Option<u64> {
        self.index.changes()
    }

    pub async fn sync_meta(&self, key: &str) -> Result<Option<String>, EngineError> {
        Ok(self.index.get_meta(key).await?)
    }

    pub async fn set_sync_meta(&self, key: &str, value: &str) -> Result<(), EngineError> {
        Ok(self.index.set_meta(key, value).await?)
    }

    pub async fn list_tree(&self, prefix: &str) -> Result<Vec<TreeEntry>, EngineError> {
        Ok(self.index.list_tree(prefix).await?)
    }

    pub async fn tree_entry(&self, path: &str) -> Result<Option<TreeEntry>, EngineError> {
        Ok(self.index.get_tree_entry(path).await?)
    }

    pub async fn set_local_file(&self, path: &str, file: &LocalFile) -> Result<(), EngineError> {
        if let Some(item) = self.index.get_item_by_path(path).await? {
            self.index.set_local_file(item.id, file).await?;
        }
        Ok(())
    }

    /// Records that a downloaded file exists neither in the folder nor in the
    /// cache any more, for example after the cache was cleaned.
    pub async fn mark_content_lost(&self, path: &str) -> Result<(), EngineError> {
        let _structure = self.quiesce_paths(&[path]).await;
        let Some(entry) = self.index.get_tree_entry(path).await? else {
            return Ok(());
        };
        if entry.dirty || entry.state != Some(FileState::Cached) {
            return Ok(());
        }
        let pinned = self
            .index
            .get_state(entry.item.id)
            .await?
            .is_some_and(|state| state.pinned);
        self.index
            .set_state(entry.item.id, FileState::CloudOnly, pinned, None)
            .await?;
        Ok(self
            .index
            .set_synced_version(entry.item.id, None, None)
            .await?)
    }

    /// Makes the next upload treat the local content as unrelated to the remote
    /// version, so that neither can replace the other.
    pub async fn forget_synced_version(&self, path: &str) -> Result<(), EngineError> {
        if let Some(item) = self.index.get_item_by_path(path).await? {
            self.index.set_synced_version(item.id, None, None).await?;
        }
        Ok(())
    }

    pub async fn list_conflicts(&self) -> Result<Vec<ConflictRecord>, EngineError> {
        Ok(self.index.list_conflicts().await?)
    }

    pub async fn list_items_by_prefix(&self, prefix: &str) -> Result<Vec<ItemRecord>, EngineError> {
        Ok(self.index.list_items_by_prefix(prefix).await?)
    }

    pub async fn list_states_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, FileState)>, EngineError> {
        Ok(self.index.list_states_by_prefix(prefix).await?)
    }

    pub async fn list_path_states_with_pin_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, FileState, bool, Option<i64>)>, EngineError> {
        Ok(self
            .index
            .list_path_states_with_pin_by_prefix(prefix)
            .await?)
    }

    pub async fn resolve_conflict_and_record(
        &self,
        path: &str,
        base: Option<&FileMetadata>,
        local: &FileMetadata,
        remote: &FileMetadata,
    ) -> Result<ConflictDecision, EngineError> {
        let decision = conflict::resolve_conflict(path, base, local, remote);
        if let ConflictDecision::KeepBoth { renamed_local } = &decision {
            self.index
                .record_conflict(path, renamed_local, now_unix(), "both-changed")
                .await?;
        }
        Ok(decision)
    }

    pub async fn run_once(&self) -> Result<bool, EngineError> {
        // The next listing asks for the account.
        if !self.is_account_confirmed() {
            return Ok(false);
        }
        let (op, interrupt, _running) = {
            let _structure = self.structure_lock.lock().await;
            let Some(started) = self.start_next_op().await? else {
                return Ok(false);
            };
            started
        };
        eprintln!("[yadiskd] op start: kind={:?} path={}", op.kind, op.path);

        // Boxed to keep the future small enough for the stack of a worker thread.
        let relocated = move_payload(&op).filter(|payload| payload.index_relocated);
        let execute = async {
            match (&op.kind, &relocated) {
                (OperationKind::Download, _) => Box::pin(self.execute_download(&op.path)).await,
                (OperationKind::Upload, _) => Box::pin(self.execute_upload(&op.path)).await,
                (OperationKind::Mkdir, _) => Box::pin(self.execute_mkdir(&op.path)).await,
                (OperationKind::Delete, _) => Box::pin(self.execute_delete(&op.path)).await,
                (OperationKind::Move, Some(payload)) => {
                    Box::pin(self.execute_relocated_move(payload)).await
                }
                (OperationKind::Move, None) => Box::pin(self.execute_move_like_op(&op)).await,
            }
        };
        let result = INTERRUPT.scope(interrupt, execute).await;
        if matches!(result, Err(EngineError::Interrupted)) {
            // As after a crash: the operation runs again from the start, and
            // finds out how far the server has got.
            self.index.release_op(&op).await?;
            eprintln!(
                "[yadiskd] op interrupted: kind={:?} path={}",
                op.kind, op.path
            );
            return Ok(true);
        }
        if let Some(payload) = &relocated {
            return Box::pin(self.finish_relocated_move(&op, payload, result)).await;
        }

        if let Err(err) = result {
            if let Some(retry_at) = next_retry_at(&err, op.attempt) {
                self.index
                    .requeue_op(&op, retry_at, Some(&err.to_string()))
                    .await?;
                eprintln!(
                    "[yadiskd] op requeued: kind={:?} path={} attempt={} retry_at={} err={}",
                    op.kind,
                    op.path,
                    op.attempt.saturating_add(1),
                    retry_at,
                    err
                );
                return Ok(true);
            }
            self.index.complete_op(&op).await?;
            if let Ok(Some(item)) = self.index.get_item_by_path(&op.path).await {
                let should_refresh_disk_info = matches!(
                    &err,
                    EngineError::Api(yadisk_core::YadiskError::Api { status, .. })
                        if matches!(
                            *status,
                            reqwest::StatusCode::PAYLOAD_TOO_LARGE
                                | reqwest::StatusCode::INSUFFICIENT_STORAGE
                        )
                ) || matches!(&err, EngineError::InsufficientCloudSpace { .. });
                if should_refresh_disk_info {
                    self.refresh_disk_info_cache();
                }
                let previous = self.index.get_state(item.id).await.ok().flatten();
                let was_dirty = previous.is_some_and(|state| state.dirty);
                let _ = self
                    .index
                    .set_state_with_meta(
                        item.id,
                        FileState::Error,
                        None,
                        Some(&err.to_string()),
                        StateMeta {
                            retry_at: None,
                            last_success_at: None,
                            last_error_at: Some(now_unix()),
                            last_accessed: None,
                            dirty: was_dirty
                                || matches!(
                                    op.kind,
                                    OperationKind::Upload | OperationKind::Mkdir
                                ),
                        },
                    )
                    .await;
            }
            eprintln!(
                "[yadiskd] op failed: kind={:?} path={} err={}",
                op.kind, op.path, err
            );
            return Err(err);
        }

        self.index.complete_op(&op).await?;
        eprintln!("[yadiskd] op done: kind={:?} path={}", op.kind, op.path);
        Ok(true)
    }

    /// Another device has used the new name first. Both stay, as with files that
    /// were edited on both sides.
    async fn move_to_conflict_name(
        &self,
        op: &Operation,
        payload: &MovePayload,
    ) -> Result<(), EngineError> {
        let _structure = self.structure_lock.lock().await;
        let taken = payload.path.as_str();
        let copy = conflict_path(taken, now_unix());
        let mut is_still_here = true;
        for later in self.index.list_queued_moves_and_deletes().await? {
            let Some(mut moved) = move_payload(&later) else {
                if let Some(path) = relocated_path(&later.path, taken, &copy) {
                    self.index.rewrite_op(&later, &path, None).await?;
                    if later.path == taken {
                        is_still_here = false;
                        break;
                    }
                }
                continue;
            };
            let leaves = moved.from == taken;
            let from = relocated_path(&moved.from, taken, &copy);
            let to = relocated_path(&moved.path, taken, &copy).filter(|_| !leaves);
            if from.is_some() || to.is_some() {
                moved.from = from.unwrap_or(moved.from);
                moved.path = to.unwrap_or(moved.path);
                self.rewrite_move(&later, &moved).await?;
            }
            if leaves {
                is_still_here = false;
                break;
            }
        }
        if is_still_here {
            self.relocate_cache(taken, &copy).await;
            self.index.relocate_tree(taken, &copy).await?;
        }
        self.index
            .record_conflict(taken, &copy, now_unix(), "name-taken")
            .await?;
        self.rewrite_move(
            op,
            &MovePayload {
                path: copy,
                ..payload.clone()
            },
        )
        .await?;
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn rewrite_move(&self, op: &Operation, payload: &MovePayload) -> Result<(), EngineError> {
        let text = serde_json::to_string(payload).map_err(|_| EngineError::OperationFailed)?;
        Ok(self
            .index
            .rewrite_op(op, &payload.path, Some(&text))
            .await?)
    }

    /// A folder that is not in the cloud yet gets its new name there at once, so
    /// what was moved into it has to go to the new name too.
    async fn redirect_queued_moves(&self, from: &str, to: &str) -> Result<(), EngineError> {
        let mut concerned = Vec::new();
        for op in self.index.list_queued_moves_and_deletes().await? {
            let Some(mut payload) = move_payload(&op) else {
                if relocated_path(from, &op.path, "").is_some() {
                    // Before that the name belonged to another folder.
                    concerned.clear();
                }
                continue;
            };
            if relocated_path(from, &payload.from, "").is_some() {
                concerned.clear();
                continue;
            }
            let source = relocated_path(&payload.from, from, to);
            let target = relocated_path(&payload.path, from, to);
            if source.is_some() || target.is_some() {
                payload.from = source.unwrap_or(payload.from);
                payload.path = target.unwrap_or(payload.path);
                concerned.push((op, payload));
            }
        }
        for (op, payload) in concerned {
            self.rewrite_move(&op, &payload).await?;
        }
        Ok(())
    }

    async fn finish_relocated_move(
        &self,
        op: &Operation,
        payload: &MovePayload,
        result: Result<(), EngineError>,
    ) -> Result<bool, EngineError> {
        let Err(err) = result else {
            self.index.complete_op(op).await?;
            self.structure_epoch.fetch_add(1, Ordering::SeqCst);
            eprintln!(
                "[yadiskd] op done: kind=Move from={} path={}",
                payload.from, payload.path
            );
            return Ok(true);
        };
        if matches!(err, EngineError::NameTaken(_)) {
            self.move_to_conflict_name(op, payload).await?;
            return Ok(true);
        }
        if let Some(retry_at) = next_retry_at(&err, op.attempt) {
            self.index.requeue_move(op, retry_at).await?;
            eprintln!(
                "[yadiskd] op requeued: kind=Move from={} path={} err={err}",
                payload.from, payload.path
            );
            return Ok(true);
        }

        // The server refused, so go back to the name it still uses, unless that
        // path has been taken locally in the meantime.
        let _structure = self.structure_lock.lock().await;
        if self.index.get_item_by_path(&payload.from).await?.is_none()
            && self.index.get_item_by_path(&payload.path).await?.is_some()
        {
            self.relocate_cache(&payload.path, &payload.from).await;
            self.index
                .relocate_tree(&payload.path, &payload.from)
                .await?;
        }
        self.index.complete_op(op).await?;
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);
        eprintln!(
            "[yadiskd] op failed: kind=Move from={} path={} err={err}",
            payload.from, payload.path
        );
        Err(err)
    }
}
