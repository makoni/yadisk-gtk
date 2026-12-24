/// Changes made through the FUSE mount. The cache holds the only local copy, so
/// it changes together with the index.
impl SyncEngine {
    /// Takes over `staged` as the new content of `path`. `base` is the hash of
    /// the version the content was derived from, if that is known.
    pub async fn commit_file(
        &self,
        path: &str,
        staged: &std::path::Path,
        base: Option<&str>,
    ) -> Result<(), EngineError> {
        let _structure = self.quiesce_paths(&[path]).await;
        if let (Some(base), Some(entry)) = (base, self.index.get_tree_entry(path).await?)
            && !entry.dirty
            && entry.item.last_synced_hash.as_deref() != Some(base)
        {
            // Removed from the cache while it was open, but still current.
            // Otherwise a newer version has arrived, so both have to be kept.
            let is_current = entry.item.hash.as_deref() == Some(base);
            self.index
                .set_synced_version(
                    entry.item.id,
                    is_current.then_some(base),
                    entry.item.modified.filter(|_| is_current),
                )
                .await?;
        }
        let target = cache_path_for(&self.cache_root, path)?;
        if let Some(parent) = target.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        tokio::fs::rename(staged, &target).await?;
        self.enqueue_upload(path).await?;
        // The cache has the only copy.
        self.flush_index().await
    }

    pub async fn make_directory(&self, path: &str) -> Result<(), EngineError> {
        let _structure = self.quiesce_paths(&[path]).await;
        self.ensure_cache_dir_for_remote(path).await?;
        self.enqueue_mkdir(path).await?;
        Ok(())
    }

    pub async fn remove_path(&self, path: &str) -> Result<(), EngineError> {
        let _structure = self.quiesce_paths(&[path]).await;
        self.remove_cached(path).await?;
        self.enqueue_delete_locked(path).await?;
        Ok(())
    }

    pub async fn rename_path(&self, from: &str, to: &str) -> Result<(), EngineError> {
        let _structure = self.quiesce_paths(&[from, to]).await;
        if self.index.get_item_by_path(from).await?.is_none() {
            return Err(EngineError::MissingItem(from.to_string()));
        }
        self.remove_cached(to).await?;
        if tokio::fs::try_exists(cache_path_for(&self.cache_root, from)?).await?
            && !self.relocate_cache(from, to).await
        {
            return Err(EngineError::OperationFailed);
        }
        self.ingest_local_move_locked(from, to).await?;
        self.flush_index().await
    }

    async fn remove_cached(&self, path: &str) -> Result<(), EngineError> {
        let cached = cache_path_for(&self.cache_root, path)?;
        let removed = match tokio::fs::symlink_metadata(&cached).await {
            Ok(meta) if meta.is_dir() => tokio::fs::remove_dir_all(&cached).await,
            Ok(_) => tokio::fs::remove_file(&cached).await,
            Err(err) => Err(err),
        };
        match removed {
            Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
            _ => Ok(()),
        }
    }

    /// Forgets what the daemon put into the sync folder for this item, so that a
    /// missing file does not look deleted by the user.
    pub(crate) async fn forget_local_file(&self, item_id: i64) -> Result<(), EngineError> {
        Ok(self.index.delete_local_file(item_id).await?)
    }
}
