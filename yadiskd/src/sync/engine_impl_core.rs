impl SyncEngine {
    pub async fn sync_directory_once(&self, path: &str) -> Result<usize, EngineError> {
        let list = self
            .call_with_fresh_client(|client| async move { client.list_directory_all(path, 100, None).await })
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
            return Ok(SyncDelta::default());
        }
        let remote_items = self.collect_remote_tree(path).await?;
        let _structure = self.structure_lock.lock().await;
        if self.structure_epoch.load(Ordering::SeqCst) != epoch
            || self.is_move_running()
            || self.index.has_pending_move().await?
        {
            return Ok(SyncDelta::default());
        }
        let local_items = self.index.list_items_by_prefix(path).await?;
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

        for item in &remote_items {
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
                last_synced_hash: item.md5.clone(),
                last_synced_modified: parse_modified(item.modified.as_deref())?,
            };
            let record = self.index.upsert_item(&input).await?;
            delta.indexed += 1;

            if let Some(resource_id) = &item.resource_id
                && let Some(previous) = local_by_resource_id.get(resource_id)
                && previous.path != item.path
            {
                if let Some(mut prev_state) = self.index.get_state(previous.id).await? {
                    // Without its content at the new path a cached file would be
                    // recreated empty and then uploaded over the remote one.
                    if input.item_type == ItemType::File
                        && !self.relocate_cache(&previous.path, &item.path).await
                        && matches!(prev_state.state, FileState::Cached)
                    {
                        prev_state.state = FileState::CloudOnly;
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
                self.index.delete_item_by_path(&previous.path).await?;
                delta.deleted += 1;
            } else if input.item_type == ItemType::File
                && self.index.get_state(record.id).await?.is_none()
            {
                self.index
                    .set_state(record.id, FileState::CloudOnly, false, None)
                    .await?;
            }

            if input.item_type == ItemType::File
                && let Some(previous) = previous_by_path
            {
                let remote_changed = previous.hash != input.hash
                    || previous.modified != input.modified
                    || previous.size != input.size;
                if remote_changed
                    && let Some(state) = self.index.get_state(record.id).await?
                    && matches!(state.state, FileState::Cached)
                {
                    self.enqueue_download(&item.path).await?;
                    delta.enqueued_downloads += 1;
                }
            }
        }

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
            // Dropping an item makes the daemon trash its local copy, so keep
            // everything whose content has not reached the cloud yet.
            if let Some(state) = self.index.get_state(old.id).await? {
                let never_seen_remotely =
                    old.resource_id.is_none() && !matches!(state.state, FileState::CloudOnly);
                let has_local_changes = old.item_type == ItemType::File && state.dirty;
                if never_seen_remotely || has_local_changes {
                    continue;
                }
            }
            self.index.delete_item_by_path(&old.path).await?;
            delta.deleted += 1;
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

    pub async fn enqueue_download(&self, path: &str) -> Result<i64, EngineError> {
        let item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;
        self.index
            .set_state(item.id, FileState::Syncing, true, None)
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
            .set_state_with_meta(
                item.id,
                FileState::Syncing,
                true,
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
                true,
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

    /// Stops the worker from touching `paths`: cancels related transfers and
    /// waits for a related running operation. No new operation starts while the
    /// returned guard is alive.
    async fn quiesce_paths(&self, paths: &[&str]) -> AsyncMutexGuard<'_, ()> {
        let guard = self.structure_lock.lock().await;
        while self.is_op_running_for(paths) {
            self.cancel_transfers_overlapping(paths);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        guard
    }

    fn is_op_running_for(&self, paths: &[&str]) -> bool {
        self.current_op
            .lock()
            .expect("current op mutex poisoned")
            .as_ref()
            .is_some_and(|op| {
                op.paths
                    .iter()
                    .any(|running| paths.iter().any(|path| paths_overlap(running, path)))
            })
    }

    fn is_move_running(&self) -> bool {
        self.current_op
            .lock()
            .expect("current op mutex poisoned")
            .as_ref()
            .is_some_and(|op| op.is_move)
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
        self.cancel_transfer(path);
        if let Some(item) = self.index.get_item_by_path(path).await? {
            self.index
                .set_state(item.id, FileState::Syncing, true, None)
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
            LocalEvent::Upload { path } => self.enqueue_upload(&path).await,
            LocalEvent::Mkdir { path } => self.enqueue_mkdir(&path).await,
            LocalEvent::Delete { path } => self.enqueue_delete(&path).await,
            LocalEvent::Move { from, to } => self.ingest_local_move(&from, &to).await,
        }
    }

    /// Applies a rename that already happened on disk. The index follows at once,
    /// otherwise the daemon would recreate the old path; the server follows
    /// through the queue.
    async fn ingest_local_move(&self, from: &str, to: &str) -> Result<i64, EngineError> {
        let _structure = self.quiesce_paths(&[from, to]).await;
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

        self.index.relocate_tree(from, to).await?;
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);

        let mut op_id = 0;
        if !never_uploaded {
            let payload = serde_json::to_string(&MovePayload {
                from: from.to_string(),
                path: to.to_string(),
                overwrite: true,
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
        let _structure = self.quiesce_paths(&[path]).await;
        self.index.delete_ops_for_path(path).await?;
        self.cancel_transfer(path);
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
        for target in targets {
            self.index
                .set_state(target.id, FileState::CloudOnly, false, None)
                .await?;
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

    pub async fn retry_path(&self, path: &str) -> Result<(), EngineError> {
        self.enqueue_download(path).await?;
        Ok(())
    }

    pub async fn state_for_path(
        &self,
        path: &str,
    ) -> Result<Option<PathDisplayState>, EngineError> {
        let Some(item) = self.index.get_item_by_path(path).await? else {
            return Ok(None);
        };
        if item.item_type == ItemType::File {
            let state = self
                .index
                .get_state(item.id)
                .await?
                .map(|state| state.state)
                .unwrap_or(FileState::CloudOnly);
            return Ok(Some(PathDisplayState::from_file_state(state)));
        }

        let descendants = self.index.list_items_by_prefix(path).await?;
        let states: HashMap<_, _> = self
            .index
            .list_states_by_prefix(path)
            .await?
            .into_iter()
            .collect();

        let mut has_file = false;
        let mut has_cloud = false;
        let mut has_cached = false;
        let mut has_syncing = false;
        let mut has_error = false;

        for descendant in descendants {
            if descendant.item_type != ItemType::File {
                continue;
            }
            has_file = true;
            let state =
                state_for_path_variant(&states, &descendant.path).unwrap_or(FileState::CloudOnly);
            match state {
                FileState::CloudOnly => has_cloud = true,
                FileState::Cached => has_cached = true,
                FileState::Syncing => has_syncing = true,
                FileState::Error => has_error = true,
            }
        }

        if !has_file {
            let own = self
                .index
                .get_state(item.id)
                .await?
                .map(|state| state.state)
                .unwrap_or(FileState::CloudOnly);
            return Ok(Some(PathDisplayState::from_file_state(own)));
        }
        if has_error {
            return Ok(Some(PathDisplayState::Error));
        }
        if has_syncing {
            return Ok(Some(PathDisplayState::Syncing));
        }
        if has_cached && has_cloud {
            return Ok(Some(PathDisplayState::Partial));
        }
        if has_cached {
            return Ok(Some(PathDisplayState::Cached));
        }
        Ok(Some(PathDisplayState::CloudOnly))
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
        let (op, _running) = {
            let _structure = self.structure_lock.lock().await;
            let Some(op) = self.index.dequeue_op().await? else {
                return Ok(false);
            };
            let mut paths = vec![op.path.clone()];
            if let Some(payload) = move_payload(&op) {
                paths = vec![payload.from, payload.path];
            }
            *self.current_op.lock().expect("current op mutex poisoned") = Some(CurrentOp {
                is_move: op.kind == OperationKind::Move,
                paths,
            });
            (op, CurrentOpGuard(self))
        };
        eprintln!("[yadiskd] op start: kind={:?} path={}", op.kind, op.path);

        let result = match op.kind.clone() {
            OperationKind::Download => self.execute_download(&op.path).await,
            OperationKind::Upload => self.execute_upload(&op.path).await,
            OperationKind::Mkdir => self.execute_mkdir(&op.path).await,
            OperationKind::Delete => {
                let delete_path = op.path.clone();
                match self
                    .call_with_fresh_client(|client| {
                        let delete_path = delete_path.clone();
                        async move { client.delete_resource(&delete_path, false).await }
                    })
                    .await
                {
                    Ok(link) => {
                        if let Some(link) = link {
                            self.wait_for_operation(link.href.as_str()).await?;
                        }
                    }
                    Err(EngineError::Api(yadisk_core::YadiskError::Api { status, .. }))
                        if status == reqwest::StatusCode::NOT_FOUND =>
                    {
                        // Resource already deleted on remote — treat as success
                    }
                    Err(err) => return Err(err),
                }
                // The path may have been reused while the deletion was queued.
                if let Some(item) = self.index.get_item_by_path(&op.path).await?
                    && self
                        .index
                        .get_state(item.id)
                        .await?
                        .is_none_or(|state| state.state == FileState::Syncing && !state.dirty)
                {
                    self.index.delete_item_by_path(&op.path).await?;
                }
                Ok(())
            }
            OperationKind::Move => {
                if let Some(payload) = move_payload(&op).filter(|payload| payload.index_relocated) {
                    return self.run_relocated_move(&op, &payload).await;
                }
                self.execute_move_like_op(&op).await
            }
        };

        if let Err(err) = result {
            if is_transient_error(&err) {
                if op.attempt.saturating_add(1) >= MAX_RETRY_ATTEMPTS {
                    eprintln!(
                        "[yadiskd] op failed permanently after retries: kind={:?} path={} err={}",
                        op.kind, op.path, err
                    );
                    return Err(err);
                }
                let retry_after = match &err {
                    EngineError::Api(api) => api
                        .retry_after_secs()
                        .map(|seconds| now_unix().saturating_add(seconds as i64)),
                    _ => None,
                }
                .unwrap_or_else(|| {
                    now_unix().saturating_add(self.backoff.delay(op.attempt + 1).as_secs() as i64)
                });
                self.index
                    .requeue_op(&op, retry_after, Some(&err.to_string()))
                    .await?;
                eprintln!(
                    "[yadiskd] op requeued: kind={:?} path={} attempt={} retry_at={}",
                    op.kind,
                    op.path,
                    op.attempt.saturating_add(1),
                    retry_after
                );
                return Ok(true);
            }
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
                let pinned = self
                    .index
                    .get_state(item.id)
                    .await
                    .ok()
                    .flatten()
                    .map(|state| state.pinned)
                    .unwrap_or(true);
                let _ = self
                    .index
                    .set_state_with_meta(
                        item.id,
                        FileState::Error,
                        pinned,
                        Some(&err.to_string()),
                        StateMeta {
                            retry_at: None,
                            last_success_at: None,
                            last_error_at: Some(now_unix()),
                            last_accessed: None,
                            dirty: matches!(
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

        eprintln!("[yadiskd] op done: kind={:?} path={}", op.kind, op.path);
        Ok(true)
    }

    async fn run_relocated_move(
        &self,
        op: &Operation,
        payload: &MovePayload,
    ) -> Result<bool, EngineError> {
        let Err(err) = self.execute_relocated_move(payload).await else {
            self.structure_epoch.fetch_add(1, Ordering::SeqCst);
            eprintln!(
                "[yadiskd] op done: kind=Move from={} path={}",
                payload.from, payload.path
            );
            return Ok(true);
        };
        let retry = match classify_move_failure(&err) {
            MoveFailure::RetryUntilDone => true,
            MoveFailure::RetryLimited => op.attempt.saturating_add(1) < MAX_RETRY_ATTEMPTS,
            MoveFailure::Rejected => false,
        };
        if retry {
            let delay = match &err {
                EngineError::Api(api) => api.retry_after_secs(),
                _ => None,
            }
            .unwrap_or_else(|| 1u64 << op.attempt.min(5));
            self.index
                .requeue_move(op, now_unix().saturating_add(delay.max(1) as i64))
                .await?;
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
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);
        eprintln!(
            "[yadiskd] op failed: kind=Move from={} path={} err={err}",
            payload.from, payload.path
        );
        Err(err)
    }
}
