impl SyncEngine {
    async fn execute_download(&self, path: &str) -> Result<(), EngineError> {
        let item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;

        if item.item_type == ItemType::Dir {
            self.ensure_cache_dir_for_remote(path).await?;
            for entry in self.index.list_tree(path).await? {
                let descendant = &entry.item;
                if descendant.item_type == ItemType::Dir {
                    self.ensure_cache_dir_for_remote(&descendant.path).await?;
                    if entry.dirty {
                        continue;
                    }
                    self.index
                        .set_state_with_meta(
                            descendant.id,
                            FileState::Cached,
                            None,
                            None,
                            StateMeta {
                                retry_at: None,
                                last_success_at: Some(now_unix()),
                                last_error_at: None,
                                last_accessed: None,
                                dirty: false,
                            },
                        )
                        .await?;
                    continue;
                }

                // For a file with unsynced changes this repeats the upload.
                if !matches!(entry.state, Some(FileState::Cached | FileState::Syncing)) {
                    self.enqueue_download(&descendant.path).await?;
                }
            }
            return Ok(());
        }
        if self
            .index
            .get_state(item.id)
            .await?
            .is_some_and(|state| state.dirty)
        {
            self.enqueue_upload(path).await?;
            return Ok(());
        }
        self.fetch_remote_content(&item).await
    }

    /// Replaces the cached content with the remote version.
    async fn fetch_remote_content(&self, item: &ItemRecord) -> Result<(), EngineError> {
        let path = item.path.as_str();
        if let Some(parent) = parent_path(path) {
            self.ensure_cache_dir_for_remote(&parent).await?;
        }

        let link = self
            .call_with_fresh_client(|client| async move { client.get_download_link(path).await })
            .await?;
        let target = cache_path_for(&self.cache_root, path)?;
        let token = self.register_transfer_token(path);
        let transfer_result = self
            .transfer
            .download_to_path_checked_cancellable(
                link.href.as_str(),
                &target,
                item.hash.as_deref(),
                Some(&token),
            )
            .await;
        self.unregister_transfer_token(path);
        match transfer_result {
            Ok(()) => {}
            Err(TransferError::Cancelled) if current_interrupt().is_cancelled() => {
                return Err(EngineError::Interrupted);
            }
            Err(TransferError::Cancelled) => {
                // The previous version, if there was one, is still in the cache.
                let state = if item.last_synced_hash.is_some() && target.is_file() {
                    FileState::Cached
                } else {
                    FileState::CloudOnly
                };
                self.index.set_state(item.id, state, None, None).await?;
                return Ok(());
            }
            Err(err) => return Err(err.into()),
        }

        let hash = match &item.hash {
            Some(hash) => hash.to_ascii_lowercase(),
            None => Self::file_md5_hex(&target).await?,
        };
        self.index
            .set_synced_version(item.id, Some(&hash), item.modified)
            .await?;
        self.index
            .set_state_with_meta(
                item.id,
                FileState::Cached,
                None,
                None,
                StateMeta {
                    retry_at: None,
                    last_success_at: Some(now_unix()),
                    last_error_at: None,
                    last_accessed: None,
                    dirty: false,
                },
            )
            .await?;
        Ok(())
    }

    async fn ensure_cache_dir_for_remote(&self, path: &str) -> Result<(), EngineError> {
        let local = cache_path_for(&self.cache_root, path)?;
        if let Ok(meta) = tokio::fs::metadata(&local).await
            && meta.is_file()
        {
            tokio::fs::remove_file(&local).await?;
        }
        tokio::fs::create_dir_all(&local).await?;
        Ok(())
    }

    async fn execute_upload(&self, path: &str) -> Result<(), EngineError> {
        let source = cache_path_for(&self.cache_root, path)?;
        let mut item = self
            .index
            .get_item_by_path(path)
            .await?
            .ok_or_else(|| EngineError::MissingItem(path.to_string()))?;
        let local_version = self.local_file_version(&source).await?;
        if let Some(max_size) = self.max_upload_size().await
            && local_version.size > max_size
        {
            return Err(EngineError::UploadTooLarge {
                size: local_version.size,
                max_size,
            });
        }
        if let Some(available) = self.available_cloud_space().await
            && local_version.size > available
        {
            return Err(EngineError::InsufficientCloudSpace {
                size: local_version.size,
                available,
            });
        }

        let remote = match self
            .call_with_fresh_client(|client| async move { client.get_resource(path).await })
            .await
        {
            Ok(resource) => Some(resource),
            Err(EngineError::Api(yadisk_core::YadiskError::Api { status, .. }))
                if status == reqwest::StatusCode::NOT_FOUND =>
            {
                None
            }
            Err(err) => return Err(err),
        };

        // An interrupted upload may have arrived. It is our own older version and
        // not somebody else's change.
        if let Some(remote) = &remote
            && let Some(remote_hash) = &remote.md5
            && item.last_synced_hash.as_ref() != Some(remote_hash)
            && let Some(sent) = self.index.uploading_hash(item.id).await?
            && sent.eq_ignore_ascii_case(remote_hash)
        {
            item.last_synced_hash = Some(remote_hash.clone());
            item.last_synced_modified = parse_modified(remote.modified.as_deref())?;
            self.index
                .set_synced_version(item.id, Some(remote_hash), item.last_synced_modified)
                .await?;
        }

        let base = if item.last_synced_hash.is_some() || item.last_synced_modified.is_some() {
            Some(FileMetadata {
                modified: item.last_synced_modified.unwrap_or(0),
                hash: item.last_synced_hash.clone(),
            })
        } else {
            None
        };

        let decision = if let Some(remote) = &remote {
            let remote_meta = FileMetadata {
                modified: parse_modified(remote.modified.as_deref())?.unwrap_or(0),
                hash: remote.md5.clone(),
            };
            self.resolve_conflict_and_record(path, base.as_ref(), &local_version.meta, &remote_meta)
                .await?
        } else {
            ConflictDecision::UploadLocal
        };

        match decision {
            ConflictDecision::NoOp => {
                self.mark_item_synced(&item, path, &local_version).await?;
            }
            ConflictDecision::UploadLocal => {
                self.upload_path_from_source(path, &source, &item, &local_version)
                    .await?;
            }
            ConflictDecision::DownloadRemote => {
                if let Some(remote) = &remote {
                    let current = self.apply_remote_snapshot(path, remote).await?;
                    Box::pin(self.fetch_remote_content(&current)).await?;
                }
            }
            ConflictDecision::KeepBoth { renamed_local } => {
                let renamed_source = cache_path_for(&self.cache_root, &renamed_local)?;
                if let Some(parent) = renamed_source.parent() {
                    tokio::fs::create_dir_all(parent).await?;
                }
                tokio::fs::copy(&source, &renamed_source).await?;
                self.enqueue_upload(&renamed_local).await?;
                if let Some(remote) = &remote {
                    // Queued separately: if one of them fails, only that one is
                    // repeated.
                    self.apply_remote_snapshot(path, remote).await?;
                    self.index.set_synced_version(item.id, None, None).await?;
                    self.index
                        .set_state(item.id, FileState::CloudOnly, None, None)
                        .await?;
                    self.enqueue_download(path).await?;
                }
            }
        }
        Ok(())
    }

    async fn local_file_version(&self, source: &std::path::Path) -> Result<LocalFileVersion, EngineError> {
        let meta = tokio::fs::symlink_metadata(source).await?;
        if !meta.is_file() {
            return Err(EngineError::UnsupportedLocalEntry {
                path: source.display().to_string(),
            });
        }
        let hash = Self::file_md5_hex(source).await?;
        let modified = meta
            .modified()
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs() as i64)
            .unwrap_or_else(now_unix);
        Ok(LocalFileVersion {
            hash: hash.clone(),
            modified,
            size: meta.len(),
            meta: FileMetadata {
                modified,
                hash: Some(hash),
            },
        })
    }

    async fn file_md5_hex(path: &std::path::Path) -> Result<String, EngineError> {
        let mut file = tokio::fs::File::open(path).await?;
        let mut hasher = Context::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let read = file.read(&mut buf).await?;
            if read == 0 {
                break;
            }
            hasher.consume(&buf[..read]);
        }
        Ok(format!("{:x}", hasher.finalize()))
    }

    async fn mark_item_synced(
        &self,
        item: &ItemRecord,
        path: &str,
        local_version: &LocalFileVersion,
    ) -> Result<(), EngineError> {
        self.index
            .upsert_item(&ItemInput {
                path: path.to_string(),
                parent_path: parent_path(path),
                name: path.split('/').next_back().unwrap_or(path).to_string(),
                item_type: item.item_type.clone(),
                size: Some(local_version.size as i64),
                modified: Some(local_version.modified),
                hash: Some(local_version.hash.clone()),
                resource_id: item.resource_id.clone(),
                last_synced_hash: Some(local_version.hash.clone()),
                last_synced_modified: Some(local_version.modified),
            })
            .await?;
        self.index.set_uploading_hash(item.id, None).await?;
        self.index
            .set_state_with_meta(
                item.id,
                FileState::Cached,
                None,
                None,
                StateMeta {
                    retry_at: None,
                    last_success_at: Some(now_unix()),
                    last_error_at: None,
                    last_accessed: None,
                    dirty: false,
                },
            )
            .await?;
        Ok(())
    }

    async fn upload_path_from_source(
        &self,
        path: &str,
        source: &std::path::Path,
        item: &ItemRecord,
        local_version: &LocalFileVersion,
    ) -> Result<(), EngineError> {
        let get_link = || {
            self.call_with_fresh_client(|client| async move {
                client.get_upload_link(path, true).await
            })
        };
        let link = match get_link().await {
            Err(err)
                if has_api_status(&err, reqwest::StatusCode::CONFLICT)
                    && self.create_remote_parents(path).await? =>
            {
                get_link().await?
            }
            link => link?,
        };
        self.index
            .set_uploading_hash(item.id, Some(&local_version.hash))
            .await?;
        let token = self.register_transfer_token(path);
        let transfer_result = self
            .transfer
            .upload_from_path_cancellable(link.href.as_str(), source, Some(&token))
            .await;
        self.unregister_transfer_token(path);
        match transfer_result {
            Ok(()) => {}
            Err(TransferError::Cancelled) if current_interrupt().is_cancelled() => {
                return Err(EngineError::Interrupted);
            }
            Err(TransferError::Cancelled) => {
                self.index
                    .set_state_with_meta(
                        item.id,
                        FileState::Cached,
                        None,
                        None,
                        StateMeta {
                            dirty: true,
                            ..StateMeta::default()
                        },
                    )
                    .await?;
                return Ok(());
            }
            Err(TransferError::Request(err))
                if matches!(
                    err.status(),
                    Some(reqwest::StatusCode::PAYLOAD_TOO_LARGE)
                        | Some(reqwest::StatusCode::INSUFFICIENT_STORAGE)
                ) =>
            {
                self.refresh_disk_info_cache();
                return Err(TransferError::Request(err).into());
            }
            Err(err) => return Err(err.into()),
        }

        // Post-upload integrity check: verify the server received the complete file
        if let Ok(remote) = self
            .call_with_fresh_client(|client| async move {
                client.get_resource_with_fields(path, Some(&["md5"])).await
            })
            .await
            && let Some(remote_md5) = &remote.md5
            && !remote_md5.eq_ignore_ascii_case(&local_version.hash)
        {
            return Err(TransferError::IntegrityMismatch {
                expected_md5: local_version.hash.clone(),
                actual_md5: remote_md5.clone(),
            }
            .into());
        }

        self.mark_item_synced(item, path, local_version).await
    }

    async fn apply_remote_snapshot(
        &self,
        path: &str,
        remote: &yadisk_core::Resource,
    ) -> Result<ItemRecord, EngineError> {
        Ok(self
            .index
            .upsert_remote_item(&ItemInput {
                path: path.to_string(),
                parent_path: parent_path(path),
                name: remote.name.clone(),
                item_type: match remote.resource_type {
                    ResourceType::File => ItemType::File,
                    ResourceType::Dir => ItemType::Dir,
                },
                size: remote.size.map(|v| v as i64),
                modified: parse_modified(remote.modified.as_deref())?,
                hash: remote.md5.clone(),
                resource_id: remote.resource_id.clone(),
                last_synced_hash: None,
                last_synced_modified: None,
            })
            .await?)
    }

    async fn execute_delete(&self, path: &str) -> Result<(), EngineError> {
        let deleted = self
            .call_with_fresh_client(|client| async move {
                client.delete_resource(path, false).await
            })
            .await;
        match deleted {
            Ok(Some(link)) => self.wait_for_operation(link.href.as_str()).await?,
            Ok(None) => {}
            // Already deleted on the server.
            Err(err) if is_not_found(&err) => {}
            Err(err) => return Err(err),
        }
        // A listing fetched before the deletion still contains the path.
        self.structure_epoch.fetch_add(1, Ordering::SeqCst);
        // The path may have been reused while the deletion was queued.
        if let Some(item) = self.index.get_item_by_path(path).await?
            && self
                .index
                .get_state(item.id)
                .await?
                .is_none_or(|state| state.state == FileState::Syncing && !state.dirty)
        {
            self.index.delete_item_by_path(path).await?;
        }
        Ok(())
    }

    async fn execute_mkdir(&self, path: &str) -> Result<(), EngineError> {
        let created = self
            .call_with_fresh_client(|client| async move { client.create_folder(path).await })
            .await;
        if let Err(err) = created {
            // The server answers 409 both when the folder exists already and
            // when its parent does not exist yet.
            let exists = has_api_status(&err, reqwest::StatusCode::CONFLICT)
                && self
                    .call_with_fresh_client(|client| async move { client.get_resource(path).await })
                    .await
                    .is_ok_and(|resource| resource.resource_type == ResourceType::Dir);
            if !exists {
                return Err(err);
            }
        }
        let item = match self.index.get_item_by_path(path).await? {
            Some(item) => item,
            None => {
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
            }
        };
        self.index
            .set_state_with_meta(
                item.id,
                FileState::Cached,
                None,
                None,
                StateMeta {
                    retry_at: None,
                    last_success_at: Some(now_unix()),
                    last_error_at: None,
                    last_accessed: None,
                    dirty: false,
                },
            )
            .await?;
        Ok(())
    }

    async fn execute_move_like_op(&self, op: &Operation) -> Result<(), EngineError> {
        let Some(payload) = &op.payload else {
            return Ok(());
        };
        let payload: MovePayload =
            serde_json::from_str(payload).map_err(|_| EngineError::OperationFailed)?;
        let source_item = self.index.get_item_by_path(&payload.from).await?;
        if payload.action != "copy"
            && source_item.is_none()
            && let Ok(target_local) = cache_path_for(&self.cache_root, &payload.path)
            && let Ok(meta) = tokio::fs::metadata(&target_local).await
        {
            if meta.is_dir() {
                return self.execute_mkdir(&payload.path).await;
            }
            if self.index.get_item_by_path(&payload.path).await?.is_none() {
                self.index
                    .upsert_item(&ItemInput {
                        path: payload.path.clone(),
                        parent_path: parent_path(&payload.path),
                        name: payload
                            .path
                            .split('/')
                            .next_back()
                            .unwrap_or(payload.path.as_str())
                            .to_string(),
                        item_type: ItemType::File,
                        size: Some(meta.len() as i64),
                        modified: None,
                        hash: None,
                        resource_id: None,
                        last_synced_hash: None,
                        last_synced_modified: None,
                    })
                    .await?;
            }
            return self.execute_upload(&payload.path).await;
        }
        let link = if payload.action == "copy" {
            let payload = &payload;
            self.call_with_fresh_client(|client| async move {
                client
                    .copy_resource(&payload.from, &payload.path, payload.overwrite)
                    .await
            })
            .await?
        } else {
            let payload = &payload;
            self.call_with_fresh_client(|client| async move {
                client
                    .move_resource(&payload.from, &payload.path, payload.overwrite)
                    .await
            })
            .await?
        };
        if let Some(link) = link {
            self.wait_for_operation(link.href.as_str()).await?;
        }

        if let Some(source) = source_item {
            let mut input = ItemInput {
                path: payload.path.clone(),
                parent_path: parent_path(&payload.path),
                name: payload
                    .path
                    .split('/')
                    .next_back()
                    .unwrap_or(payload.path.as_str())
                    .to_string(),
                item_type: source.item_type.clone(),
                size: source.size,
                modified: source.modified,
                hash: source.hash.clone(),
                resource_id: source.resource_id.clone(),
                last_synced_hash: source.last_synced_hash.clone(),
                last_synced_modified: source.last_synced_modified,
            };
            if input.name.is_empty() {
                input.name = payload.path.clone();
            }
            let target = self.index.upsert_item(&input).await?;
            if let Some(state) = self.index.get_state(source.id).await? {
                self.index
                    .set_state_with_meta(
                        target.id,
                        state.state,
                        state.pinned,
                        state.last_error.as_deref(),
                        StateMeta {
                            retry_at: state.retry_at,
                            last_success_at: Some(now_unix()),
                            last_error_at: state.last_error_at,
                            last_accessed: state.last_accessed,
                            dirty: false,
                        },
                    )
                    .await?;
            }
            if payload.action != "copy" {
                self.index.delete_item_by_path(&payload.from).await?;
            }
        }
        Ok(())
    }

    /// Repeats on the server a rename the index already contains.
    async fn execute_relocated_move(&self, payload: &MovePayload) -> Result<(), EngineError> {
        let (from, to) = (payload.from.as_str(), payload.path.as_str());
        let request = || {
            self.call_with_fresh_client(|client| async move {
                client.move_resource(from, to, payload.overwrite).await
            })
        };
        let is_conflict = |err: &EngineError| has_api_status(err, reqwest::StatusCode::CONFLICT);
        let mut moved = request().await;
        if moved.as_ref().is_err_and(is_conflict) && self.create_remote_parents(to).await? {
            moved = request().await;
        }
        if !payload.overwrite && moved.as_ref().is_err_and(is_conflict) {
            match self
                .call_with_fresh_client(|client| async move { client.get_resource(from).await })
                .await
            {
                Ok(_) => return Err(EngineError::NameTaken(to.to_string())),
                // An earlier attempt has succeeded.
                Err(err) if is_not_found(&err) => return Ok(()),
                Err(err) => return Err(err),
            }
        }
        match moved {
            Ok(Some(link)) => return self.wait_for_operation(link.href.as_str()).await,
            Ok(None) => return Ok(()),
            Err(err) if is_not_found(&err) => {}
            Err(err) => return Err(err),
        }

        // No source on the server. Either an earlier attempt succeeded and its
        // response was lost, or the source never got there.
        match self
            .call_with_fresh_client(|client| async move { client.get_resource(to).await })
            .await
        {
            Ok(_) => return Ok(()),
            Err(err) if is_not_found(&err) => {}
            Err(err) => return Err(err),
        }
        for item in self.index.list_items_by_prefix(to).await? {
            if item.item_type == ItemType::Dir {
                self.enqueue_mkdir(&item.path).await?;
            } else if self
                .index
                .get_state(item.id)
                .await?
                .is_some_and(|state| state.dirty || matches!(state.state, FileState::Cached))
            {
                self.enqueue_upload(&item.path).await?;
            }
        }
        Ok(())
    }

    /// Creates the folders a file is to be put in, if they are missing. Returns
    /// whether there was anything to create.
    async fn create_remote_parents(&self, path: &str) -> Result<bool, EngineError> {
        let mut missing = Vec::new();
        for folder in ancestors(path) {
            let name = folder.as_str();
            match self
                .call_with_fresh_client(|client| async move { client.get_resource(name).await })
                .await
            {
                Ok(_) => break,
                Err(err) if is_not_found(&err) => missing.push(folder),
                Err(err) => return Err(err),
            }
        }
        for folder in missing.iter().rev() {
            let name = folder.as_str();
            match self
                .call_with_fresh_client(|client| async move { client.create_folder(name).await })
                .await
            {
                // Created by somebody else a moment ago.
                Err(err) if has_api_status(&err, reqwest::StatusCode::CONFLICT) => {}
                result => {
                    result?;
                }
            }
        }
        Ok(!missing.is_empty())
    }

    async fn wait_for_operation(&self, operation_url: &str) -> Result<(), EngineError> {
        let deadline = Instant::now() + OPERATION_TIMEOUT;
        for attempt in 0u32.. {
            match self
                .call_with_fresh_client(
                    |client| async move { client.get_operation_status(operation_url).await },
                )
                .await?
            {
                OperationStatus::Success => return Ok(()),
                OperationStatus::Failure => return Err(EngineError::OperationFailed),
                OperationStatus::InProgress if Instant::now() > deadline => break,
                OperationStatus::InProgress => {
                    // The next request notices an interruption.
                    let _ = tokio::time::timeout(
                        self.backoff.delay(attempt),
                        current_interrupt().cancelled_owned(),
                    )
                    .await;
                }
            }
        }
        Err(EngineError::OperationFailed)
    }

    async fn collect_remote_tree(
        &self,
        root: &str,
    ) -> Result<Vec<yadisk_core::Resource>, EngineError> {
        let mut stack = vec![root.to_string()];
        let mut out = Vec::new();
        while let Some(path) = stack.pop() {
            let items = self
                .call_with_fresh_client(|client| {
                    let path = path.clone();
                    async move { client.list_directory_all(&path, LISTING_PAGE_SIZE, None).await }
                })
                .await?;
            for item in items {
                if item.resource_type == ResourceType::Dir {
                    stack.push(item.path.clone());
                }
                out.push(item);
            }
        }
        Ok(out)
    }
}
