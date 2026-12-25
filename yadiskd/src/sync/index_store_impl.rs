impl IndexStore {
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self {
            pool,
            changes: None,
        }
    }

    pub async fn new(database_url: &str) -> Result<Self, IndexError> {
        let pool = SqlitePool::connect(database_url).await?;
        let store = Self::from_pool(pool);
        store.init().await?;
        Ok(store)
    }

    pub async fn new_default() -> Result<Self, IndexError> {
        let db_path = default_db_path()?;
        if let Some(parent) = db_path.parent() {
            fs::create_dir_all(parent)?;
        }
        Self::open(&db_path).await
    }

    pub async fn open(db_path: &Path) -> Result<Self, IndexError> {
        let options = SqliteConnectOptions::new()
            .filename(db_path)
            .create_if_missing(true)
            // Waiting for the disk after each of thousands of rows would take
            // minutes. After a power failure the last changes may be missing,
            // which the scan at the start finds out.
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal)
            .pragma("foreign_keys", "ON")
            // Unlike the default, paths differ in case.
            .pragma("case_sensitive_like", "ON");
        let changes = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&changes);
        let pool = SqlitePoolOptions::new()
            .after_connect(move |connection, _| {
                let counter = Arc::clone(&counter);
                Box::pin(async move {
                    connection
                        .lock_handle()
                        .await?
                        .set_update_hook(move |_| {
                            counter.fetch_add(1, Ordering::SeqCst);
                        });
                    Ok(())
                })
            })
            .connect_with(options)
            .await?;
        let store = Self {
            pool,
            changes: Some(changes),
        };
        store.init().await?;
        Ok(store)
    }

    /// Waits until everything written so far survives a power failure.
    pub async fn flush(&self) -> Result<(), IndexError> {
        sqlx::query("PRAGMA wal_checkpoint(PASSIVE)")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// A number that differs if the index may have changed in this process.
    pub fn changes(&self) -> Option<u64> {
        Some(self.changes.as_ref()?.load(Ordering::SeqCst))
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn init(&self) -> Result<(), IndexError> {
        sqlx::query("PRAGMA foreign_keys = ON")
            .execute(&self.pool)
            .await?;
        sqlx::query("PRAGMA case_sensitive_like = ON")
            .execute(&self.pool)
            .await?;
        MIGRATOR.run(&self.pool).await?;
        Ok(())
    }

    pub async fn upsert_item(&self, item: &ItemInput) -> Result<ItemRecord, IndexError> {
        sqlx::query(
            "\n            INSERT INTO items (\n                path,\n                parent_path,\n                name,\n                item_type,\n                size,\n                modified,\n                hash,\n                resource_id,\n                last_synced_hash,\n                last_synced_modified\n            )\n            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)\n            ON CONFLICT(path) DO UPDATE SET\n                parent_path = excluded.parent_path,\n                name = excluded.name,\n                item_type = excluded.item_type,\n                size = excluded.size,\n                modified = excluded.modified,\n                hash = excluded.hash,\n                resource_id = excluded.resource_id,\n                last_synced_hash = excluded.last_synced_hash,\n                last_synced_modified = excluded.last_synced_modified;\n            ",
        )
        .bind(&item.path)
        .bind(&item.parent_path)
        .bind(&item.name)
        .bind(item.item_type.as_str())
        .bind(item.size)
        .bind(item.modified)
        .bind(&item.hash)
        .bind(&item.resource_id)
        .bind(&item.last_synced_hash)
        .bind(item.last_synced_modified)
        .execute(&self.pool)
        .await?;

        self.get_item_by_path(&item.path)
            .await?
            .ok_or(IndexError::MissingItem)
    }

    /// Records what a remote listing says about an item. The base version of a
    /// known item stays, because its new content has not been fetched.
    pub async fn upsert_remote_item(&self, item: &ItemInput) -> Result<ItemRecord, IndexError> {
        let known = self.get_item_by_path(&item.path).await?;
        self.upsert_item(&ItemInput {
            last_synced_hash: known.as_ref().and_then(|known| known.last_synced_hash.clone()),
            last_synced_modified: known.as_ref().and_then(|known| known.last_synced_modified),
            ..item.clone()
        })
        .await
    }

    /// Records which version of the content is stored locally, if any.
    pub async fn set_synced_version(
        &self,
        item_id: i64,
        hash: Option<&str>,
        modified: Option<i64>,
    ) -> Result<(), IndexError> {
        sqlx::query(
            "UPDATE items SET last_synced_hash = ?1, last_synced_modified = ?2 WHERE id = ?3",
        )
        .bind(hash)
        .bind(modified)
        .bind(item_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Remembers the version being sent. If the answer is lost, the server may
    /// have it anyway.
    pub async fn set_uploading_hash(
        &self,
        item_id: i64,
        hash: Option<&str>,
    ) -> Result<(), IndexError> {
        sqlx::query("UPDATE items SET uploading_hash = ?1 WHERE id = ?2")
            .bind(hash)
            .bind(item_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn uploading_hash(&self, item_id: i64) -> Result<Option<String>, IndexError> {
        Ok(
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT uploading_hash FROM items WHERE id = ?1",
            )
            .bind(item_id)
            .fetch_optional(&self.pool)
            .await?
            .flatten(),
        )
    }

    pub async fn set_local_file(&self, item_id: i64, file: &LocalFile) -> Result<(), IndexError> {
        sqlx::query(
            "INSERT OR REPLACE INTO local_files
                (item_id, size, modified_ns, inode, created_ns, hash)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        )
        .bind(item_id)
        .bind(file.size)
        .bind(file.modified_ns)
        .bind(file.inode)
        .bind(file.created_ns)
        .bind(&file.hash)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Empties the index and notes the account it is for from now on.
    pub async fn clear_for_account(&self, key: &str, uid: &str) -> Result<(), IndexError> {
        let mut tx = self.pool.begin().await?;
        for table in [
            "ops_queue",
            "conflicts",
            "local_files",
            "states",
            "items",
            "sync_cursor",
            "sync_meta",
        ] {
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM {table}")))
                .execute(&mut *tx)
                .await?;
        }
        sqlx::query("INSERT INTO sync_meta (key, value) VALUES (?1, ?2)")
            .bind(key)
            .bind(uid)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_meta(&self, key: &str) -> Result<Option<String>, IndexError> {
        let row = sqlx::query("SELECT value FROM sync_meta WHERE key = ?1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.map(|row| row.try_get("value")).transpose()?)
    }

    pub async fn set_meta(&self, key: &str, value: &str) -> Result<(), IndexError> {
        sqlx::query("INSERT OR REPLACE INTO sync_meta (key, value) VALUES (?1, ?2)")
            .bind(key)
            .bind(value)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn list_tree(&self, prefix: &str) -> Result<Vec<TreeEntry>, IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        let rows = sqlx::query(
            "SELECT i.id, i.path, i.parent_path, i.name, i.item_type, i.size, i.modified, i.hash,
                    i.resource_id, i.last_synced_hash, i.last_synced_modified,
                    s.state, s.dirty, s.pinned,
                    l.item_id AS local_id, l.size AS local_size, l.modified_ns, l.inode,
                    l.created_ns, l.hash AS local_hash
             FROM items i
             LEFT JOIN states s ON s.item_id = i.id
             LEFT JOIN local_files l ON l.item_id = i.id
             WHERE i.path = ?1 OR i.path LIKE ?2 ESCAPE '\\'
                OR i.path = ?3 OR i.path LIKE ?4 ESCAPE '\\'
             ORDER BY i.path ASC",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(tree_entry_from_row).collect()
    }

    /// The visible content of a folder. Paths whose deletion is queued are gone
    /// for the user.
    pub async fn list_children(&self, dir: &str) -> Result<Vec<TreeEntry>, IndexError> {
        let dir = dir.trim_end_matches('/');
        let rows = sqlx::query(
            "SELECT i.id, i.path, i.parent_path, i.name, i.item_type, i.size, i.modified, i.hash,
                    i.resource_id, i.last_synced_hash, i.last_synced_modified,
                    s.state, s.dirty, s.pinned,
                    l.item_id AS local_id, l.size AS local_size, l.modified_ns, l.inode,
                    l.created_ns, l.hash AS local_hash
             FROM items i
             LEFT JOIN states s ON s.item_id = i.id
             LEFT JOIN local_files l ON l.item_id = i.id
             WHERE i.parent_path IN (?1, ?1 || '/')
                AND (COALESCE(s.dirty, 0) = 1 OR NOT EXISTS (
                    SELECT 1 FROM ops_queue o WHERE o.kind = 'delete' AND o.path = i.path
                ))
             ORDER BY i.path ASC",
        )
        .bind(dir)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(tree_entry_from_row).collect()
    }

    /// Like `get_tree_entry`, but only for what `list_children` shows.
    pub async fn get_visible_entry(&self, path: &str) -> Result<Option<TreeEntry>, IndexError> {
        let Some(entry) = self.get_tree_entry(path).await? else {
            return Ok(None);
        };
        let deleted = !entry.dirty && self.has_op(OperationKind::Delete, path).await?;
        Ok((!deleted).then_some(entry))
    }

    pub async fn delete_local_file(&self, item_id: i64) -> Result<(), IndexError> {
        sqlx::query("DELETE FROM local_files WHERE item_id = ?1")
            .bind(item_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn get_tree_entry(&self, path: &str) -> Result<Option<TreeEntry>, IndexError> {
        let row = sqlx::query(
            "SELECT i.id, i.path, i.parent_path, i.name, i.item_type, i.size, i.modified, i.hash,
                    i.resource_id, i.last_synced_hash, i.last_synced_modified,
                    s.state, s.dirty, s.pinned,
                    l.item_id AS local_id, l.size AS local_size, l.modified_ns, l.inode,
                    l.created_ns, l.hash AS local_hash
             FROM items i
             LEFT JOIN states s ON s.item_id = i.id
             LEFT JOIN local_files l ON l.item_id = i.id
             WHERE i.path = ?1",
        )
        .bind(path)
        .fetch_optional(&self.pool)
        .await?;
        row.as_ref().map(tree_entry_from_row).transpose()
    }

    pub async fn get_item_by_path(&self, path: &str) -> Result<Option<ItemRecord>, IndexError> {
        let row = sqlx::query(
            "SELECT id, path, parent_path, name, item_type, size, modified, hash, resource_id, last_synced_hash, last_synced_modified FROM items WHERE path = ?1",
        )
        .bind(path)
        .fetch_optional(&self.pool)
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let item_type: String = row.try_get("item_type")?;
        Ok(Some(ItemRecord {
            id: row.try_get("id")?,
            path: row.try_get("path")?,
            parent_path: row.try_get("parent_path")?,
            name: row.try_get("name")?,
            item_type: ItemType::parse(&item_type)?,
            size: row.try_get("size")?,
            modified: row.try_get("modified")?,
            hash: row.try_get("hash")?,
            resource_id: row.try_get("resource_id")?,
            last_synced_hash: row.try_get("last_synced_hash")?,
            last_synced_modified: row.try_get("last_synced_modified")?,
        }))
    }

    pub async fn list_items_by_prefix(&self, prefix: &str) -> Result<Vec<ItemRecord>, IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        let rows = sqlx::query(
            "SELECT id, path, parent_path, name, item_type, size, modified, hash, resource_id, last_synced_hash, last_synced_modified
             FROM items
             WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\' OR path = ?3 OR path LIKE ?4 ESCAPE '\\'
             ORDER BY path ASC",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let item_type: String = row.try_get("item_type")?;
            out.push(ItemRecord {
                id: row.try_get("id")?,
                path: row.try_get("path")?,
                parent_path: row.try_get("parent_path")?,
                name: row.try_get("name")?,
                item_type: ItemType::parse(&item_type)?,
                size: row.try_get("size")?,
                modified: row.try_get("modified")?,
                hash: row.try_get("hash")?,
                resource_id: row.try_get("resource_id")?,
                last_synced_hash: row.try_get("last_synced_hash")?,
                last_synced_modified: row.try_get("last_synced_modified")?,
            });
        }
        Ok(out)
    }

    pub async fn delete_item_by_path(&self, path: &str) -> Result<(), IndexError> {
        sqlx::query("DELETE FROM items WHERE path = ?1")
            .bind(path)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// `pinned` tells whether the user wants to have the file offline. `None`
    /// keeps the answer.
    pub async fn set_state(
        &self,
        item_id: i64,
        state: FileState,
        pinned: impl Into<Option<bool>>,
        last_error: Option<&str>,
    ) -> Result<(), IndexError> {
        self.set_state_with_meta(item_id, state, pinned, last_error, StateMeta::default())
            .await
    }

    pub async fn set_state_with_meta(
        &self,
        item_id: i64,
        state: FileState,
        pinned: impl Into<Option<bool>>,
        last_error: Option<&str>,
        meta: StateMeta,
    ) -> Result<(), IndexError> {
        sqlx::query(
            "\n            INSERT INTO states (\n                item_id,\n                state,\n                pinned,\n                last_error,\n                retry_at,\n                last_success_at,\n                last_error_at,\n                last_accessed,\n                dirty\n            )\n            VALUES (?1, ?2, COALESCE(?3, 0), ?4, ?5, ?6, ?7, ?8, ?9)\n            ON CONFLICT(item_id) DO UPDATE SET\n                state = excluded.state,\n                pinned = COALESCE(?3, states.pinned),\n                last_error = excluded.last_error,\n                retry_at = excluded.retry_at,\n                last_success_at = excluded.last_success_at,\n                last_error_at = excluded.last_error_at,\n                last_accessed = COALESCE(excluded.last_accessed, states.last_accessed),\n                dirty = excluded.dirty;\n            ",
        )
        .bind(item_id)
        .bind(state.as_str())
        .bind(pinned.into())
        .bind(last_error)
        .bind(meta.retry_at)
        .bind(meta.last_success_at)
        .bind(meta.last_error_at)
        .bind(meta.last_accessed)
        .bind(if meta.dirty { 1 } else { 0 })
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_state(&self, item_id: i64) -> Result<Option<StateRecord>, IndexError> {
        let row =
            sqlx::query(
                "SELECT item_id, state, pinned, last_error, retry_at, last_success_at, last_error_at, last_accessed, dirty FROM states WHERE item_id = ?1",
            )
                .bind(item_id)
                .fetch_optional(&self.pool)
                .await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let state: String = row.try_get("state")?;
        let pinned: i64 = row.try_get("pinned")?;
        let dirty: i64 = row.try_get("dirty")?;

        Ok(Some(StateRecord {
            item_id: row.try_get("item_id")?,
            state: FileState::parse(&state)?,
            pinned: pinned != 0,
            last_error: row.try_get("last_error")?,
            retry_at: row.try_get("retry_at")?,
            last_success_at: row.try_get("last_success_at")?,
            last_error_at: row.try_get("last_error_at")?,
            last_accessed: row.try_get("last_accessed")?,
            dirty: dirty != 0,
        }))
    }

    pub async fn list_states_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, FileState)>, IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        let rows = sqlx::query(
            "SELECT i.path, s.state
             FROM states s
             JOIN items i ON i.id = s.item_id
             WHERE i.path = ?1 OR i.path LIKE ?2 ESCAPE '\\' OR i.path = ?3 OR i.path LIKE ?4 ESCAPE '\\'
             ORDER BY i.path ASC",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let path: String = row.try_get("path")?;
            let state: String = row.try_get("state")?;
            out.push((path, FileState::parse(&state)?));
        }
        Ok(out)
    }

    pub async fn list_path_states_with_pin_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, FileState, bool, Option<i64>)>, IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        let rows = sqlx::query(
            "SELECT i.path, s.state, s.pinned, s.last_accessed
             FROM states s
             JOIN items i ON i.id = s.item_id
             WHERE i.path = ?1 OR i.path LIKE ?2 ESCAPE '\\' OR i.path = ?3 OR i.path LIKE ?4 ESCAPE '\\'
             ORDER BY i.path ASC",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let path: String = row.try_get("path")?;
            let state: String = row.try_get("state")?;
            let pinned: i64 = row.try_get("pinned")?;
            let last_accessed: Option<i64> = row.try_get("last_accessed")?;
            out.push((path, FileState::parse(&state)?, pinned != 0, last_accessed));
        }
        Ok(out)
    }

    pub async fn touch_accessed_by_path(
        &self,
        path: &str,
        accessed_at: i64,
    ) -> Result<(), IndexError> {
        let [candidate_a, candidate_b] = prefix_variants(path);
        sqlx::query(
            "UPDATE states
             SET last_accessed = ?1
             WHERE item_id IN (
                 SELECT id FROM items WHERE path = ?2 OR path = ?3
             )",
        )
        .bind(accessed_at)
        .bind(candidate_a)
        .bind(candidate_b)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn list_pinned_cloud_only_paths_by_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<String>, IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        let rows = sqlx::query(
            "SELECT i.path
             FROM states s
             JOIN items i ON i.id = s.item_id
             WHERE (i.path = ?1 OR i.path LIKE ?2 ESCAPE '\\' OR i.path = ?3 OR i.path LIKE ?4 ESCAPE '\\')
                AND s.pinned = 1
                AND s.state = 'cloud_only'
             ORDER BY i.path ASC",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| row.try_get::<String, _>("path").map_err(IndexError::from))
            .collect()
    }

    pub async fn list_problems(
        &self,
    ) -> Result<Vec<(String, Option<String>, Option<i64>)>, IndexError> {
        Ok(sqlx::query_as(
            "SELECT i.path, s.last_error, s.retry_at
             FROM states s
             JOIN items i ON i.id = s.item_id
             WHERE s.state = 'error'
             ORDER BY i.path ASC",
        )
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn set_pinned(&self, item_id: i64, pinned: bool) -> Result<(), IndexError> {
        sqlx::query("UPDATE states SET pinned = ?1 WHERE item_id = ?2")
            .bind(if pinned { 1 } else { 0 })
            .bind(item_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn set_sync_cursor(
        &self,
        cursor: Option<&str>,
        last_sync: Option<i64>,
    ) -> Result<(), IndexError> {
        sqlx::query(
            "\n            INSERT INTO sync_cursor (id, cursor, last_sync)\n            VALUES (1, ?1, ?2)\n            ON CONFLICT(id) DO UPDATE SET\n                cursor = excluded.cursor,\n                last_sync = excluded.last_sync;\n            ",
        )
        .bind(cursor)
        .bind(last_sync)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_sync_cursor(&self) -> Result<SyncCursor, IndexError> {
        let row = sqlx::query("SELECT cursor, last_sync FROM sync_cursor WHERE id = 1")
            .fetch_optional(&self.pool)
            .await?;

        if let Some(row) = row {
            Ok(SyncCursor {
                cursor: row.try_get("cursor")?,
                last_sync: row.try_get("last_sync")?,
            })
        } else {
            Ok(SyncCursor {
                cursor: None,
                last_sync: None,
            })
        }
    }

    /// Adds an operation or refreshes the queued one. If the same operation is
    /// running right now, it will run once more.
    pub async fn enqueue_op(&self, op: &Operation) -> Result<i64, IndexError> {
        let result = sqlx::query(
            "INSERT INTO ops_queue (kind, path, payload, attempt, retry_at, priority) VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(kind, path) DO UPDATE SET
                payload = excluded.payload,
                attempt = MIN(ops_queue.attempt, excluded.attempt),
                retry_at = excluded.retry_at,
                priority = MAX(ops_queue.priority, excluded.priority),
                in_progress = 0",
        )
            .bind(operation_kind_as_str(&op.kind))
            .bind(&op.path)
            .bind(&op.payload)
            .bind(op.attempt)
            .bind(op.retry_at)
            .bind(op.priority)
            .execute(&self.pool)
            .await?;

        Ok(result.last_insert_rowid())
    }

    /// Drops queued work for a path. Queued moves stay: the remote file still has
    /// its old name until they run, so later operations depend on them.
    pub async fn delete_ops_for_path(&self, path: &str) -> Result<(), IndexError> {
        sqlx::query("DELETE FROM ops_queue WHERE path = ?1 AND kind != 'move'")
            .bind(path)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Drops a queued operation that has not started yet.
    pub async fn delete_queued_op(
        &self,
        kind: OperationKind,
        path: &str,
    ) -> Result<(), IndexError> {
        sqlx::query("DELETE FROM ops_queue WHERE kind = ?1 AND path = ?2 AND in_progress = 0")
            .bind(operation_kind_as_str(&kind))
            .bind(path)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn delete_ops_by_prefix(&self, prefix: &str) -> Result<(), IndexError> {
        let [prefix_a, prefix_b] = prefix_variants(prefix);
        let pattern_a = like_pattern_for_prefix(&prefix_a);
        let pattern_b = like_pattern_for_prefix(&prefix_b);
        sqlx::query(
            "DELETE FROM ops_queue
             WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\' OR path = ?3 OR path LIKE ?4 ESCAPE '\\'",
        )
        .bind(prefix_a)
        .bind(pattern_a)
        .bind(prefix_b)
        .bind(pattern_b)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Forgets a finished operation, unless it was requested again meanwhile.
    pub async fn complete_op(&self, op: &Operation) -> Result<(), IndexError> {
        sqlx::query("DELETE FROM ops_queue WHERE kind = ?1 AND path = ?2 AND in_progress = 1")
            .bind(operation_kind_as_str(&op.kind))
            .bind(&op.path)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Puts an interrupted operation back.
    pub async fn release_op(&self, op: &Operation) -> Result<(), IndexError> {
        sqlx::query("UPDATE ops_queue SET in_progress = 0 WHERE kind = ?1 AND path = ?2")
            .bind(operation_kind_as_str(&op.kind))
            .bind(&op.path)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Schedules another attempt of a failed operation.
    pub async fn requeue_op(
        &self,
        op: &Operation,
        retry_at: i64,
        last_error: Option<&str>,
    ) -> Result<(), IndexError> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        self.schedule_retry(op, retry_at).await?;
        // A path being deleted has to stay hidden until the server agrees.
        if op.kind == OperationKind::Delete {
            return Ok(());
        }
        if let Some(item) = self.get_item_by_path(&op.path).await? {
            let previous = self.get_state(item.id).await?;
            let was_dirty = previous.as_ref().is_some_and(|state| state.dirty);
            self.set_state_with_meta(
                item.id,
                FileState::Error,
                None,
                last_error,
                StateMeta {
                    retry_at: Some(retry_at),
                    last_success_at: None,
                    last_error_at: Some(now),
                    last_accessed: None,
                    dirty: was_dirty
                        || matches!(op.kind, OperationKind::Upload | OperationKind::Mkdir),
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn schedule_retry(&self, op: &Operation, retry_at: i64) -> Result<(), IndexError> {
        sqlx::query(
            "INSERT INTO ops_queue (kind, path, payload, attempt, retry_at, priority)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(kind, path) DO UPDATE SET
                attempt = excluded.attempt,
                retry_at = excluded.retry_at,
                in_progress = 0
             WHERE ops_queue.in_progress = 1",
        )
        .bind(operation_kind_as_str(&op.kind))
        .bind(&op.path)
        .bind(&op.payload)
        .bind(op.attempt.saturating_add(1))
        .bind(retry_at)
        .bind(op.priority)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Returns operations interrupted by a crash or shutdown to the queue. Must
    /// run before any operation starts.
    pub async fn reset_interrupted_ops(&self) -> Result<u64, IndexError> {
        let result = sqlx::query("UPDATE ops_queue SET in_progress = 0 WHERE in_progress != 0")
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected())
    }

    /// Makes delayed operations run now, for example when the network is back.
    pub async fn clear_retry_delays(&self) -> Result<(), IndexError> {
        sqlx::query("UPDATE ops_queue SET retry_at = NULL, attempt = 0 WHERE retry_at IS NOT NULL")
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Paths that still wait for some work, although nothing is queued for them.
    pub async fn list_orphaned_paths(&self) -> Result<Vec<String>, IndexError> {
        let rows = sqlx::query(
            "SELECT i.path FROM items i
             JOIN states s ON s.item_id = i.id
             WHERE (s.dirty = 1 OR s.state = 'syncing')
                AND NOT EXISTS (
                    SELECT 1 FROM ops_queue o WHERE o.path = i.path AND o.kind != 'move'
                )
             ORDER BY i.path ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| row.try_get::<String, _>("path").map_err(IndexError::from))
            .collect()
    }

    /// Paths whose deletion failed and waits for another attempt.
    pub async fn list_delayed_deletes(&self) -> Result<Vec<String>, IndexError> {
        let rows = sqlx::query(
            "SELECT path FROM ops_queue
             WHERE kind = 'delete' AND retry_at > CAST(strftime('%s','now') AS INTEGER)",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| row.try_get::<String, _>("path").map_err(IndexError::from))
            .collect()
    }

    pub async fn has_op(&self, kind: OperationKind, path: &str) -> Result<bool, IndexError> {
        let row = sqlx::query("SELECT 1 FROM ops_queue WHERE kind = ?1 AND path = ?2")
            .bind(operation_kind_as_str(&kind))
            .bind(path)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.is_some())
    }

    pub async fn has_pending_move(&self) -> Result<bool, IndexError> {
        let row = sqlx::query("SELECT 1 FROM ops_queue WHERE kind = 'move' LIMIT 1")
            .fetch_optional(&self.pool)
            .await?;
        Ok(row.is_some())
    }

    /// Queues a move without merging it into another one with the same target.
    /// Moves must all run, in order; the real paths live in the payload and
    /// `path` is only a unique key.
    pub async fn enqueue_move_op(&self, op: &Operation) -> Result<i64, IndexError> {
        let mut op = op.clone();
        op.path = self.unique_move_key(&op.path).await?;
        self.enqueue_op(&op).await
    }

    /// Delays a failed move. It keeps its place in the queue, and `dequeue_op`
    /// holds everything else until `retry_at`, because later operations use the
    /// new paths.
    pub async fn requeue_move(&self, op: &Operation, retry_at: i64) -> Result<(), IndexError> {
        self.schedule_retry(op, retry_at).await
    }

    /// Renames and deletions that have not started yet, in their order.
    pub async fn list_queued_moves_and_deletes(&self) -> Result<Vec<Operation>, IndexError> {
        let rows = sqlx::query(
            "SELECT kind, path, payload, attempt, retry_at, priority FROM ops_queue
             WHERE kind IN ('move', 'delete') AND in_progress = 0 ORDER BY id ASC",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|row| {
                Ok(Operation {
                    kind: parse_operation_kind(&row.try_get::<String, _>("kind")?)?,
                    path: row.try_get("path")?,
                    payload: row.try_get("payload")?,
                    attempt: row.try_get("attempt")?,
                    retry_at: row.try_get("retry_at")?,
                    priority: row.try_get("priority")?,
                })
            })
            .collect()
    }

    /// Changes an operation without losing its place in the queue. It runs again
    /// if it was running.
    pub async fn rewrite_op(
        &self,
        op: &Operation,
        path: &str,
        payload: Option<&str>,
    ) -> Result<(), IndexError> {
        let key = if op.kind == OperationKind::Move && op.path != path {
            self.unique_move_key(path).await?
        } else {
            path.to_string()
        };
        sqlx::query(
            "UPDATE OR REPLACE ops_queue
             SET path = ?1, payload = ?2, in_progress = 0, attempt = 0, retry_at = NULL
             WHERE kind = ?3 AND path = ?4",
        )
        .bind(key)
        .bind(payload)
        .bind(operation_kind_as_str(&op.kind))
        .bind(&op.path)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn unique_move_key(&self, path: &str) -> Result<String, IndexError> {
        let mut key = path.to_string();
        let mut suffix = 0u32;
        while self.has_op(OperationKind::Move, &key).await? {
            suffix += 1;
            key = format!("{path}#{suffix}");
        }
        Ok(key)
    }

    /// Renames an indexed item with everything below it, together with queued
    /// uploads, downloads and folder creations. Anything already indexed at the
    /// target is replaced. Queued moves and deletes keep their paths: they run
    /// before this rename reaches the server.
    pub async fn relocate_tree(&self, from: &str, to: &str) -> Result<(), IndexError> {
        let from = from.trim_end_matches('/');
        let to = to.trim_end_matches('/');
        let from_children = like_pattern_for_prefix(from);
        let to_children = like_pattern_for_prefix(to);
        let mut tx = self.pool.begin().await?;

        sqlx::query("DELETE FROM items WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\'")
            .bind(to)
            .bind(&to_children)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM ops_queue WHERE kind IN ('upload', 'download', 'mkdir') AND (path = ?1 OR path LIKE ?2 ESCAPE '\\')")
        .bind(to)
        .bind(&to_children)
        .execute(&mut *tx)
        .await?;

        let rows = sqlx::query(
            "SELECT id, path FROM items WHERE path = ?1 OR path LIKE ?2 ESCAPE '\\'",
        )
        .bind(from)
        .bind(&from_children)
        .fetch_all(&mut *tx)
        .await?;
        for row in rows {
            let id: i64 = row.try_get("id")?;
            let path: String = row.try_get("path")?;
            let Some(new_path) = relocated_path(&path, from, to) else {
                continue;
            };
            let (parent, name) = split_parent(&new_path);
            sqlx::query("UPDATE items SET path = ?1, parent_path = ?2, name = ?3 WHERE id = ?4")
                .bind(&new_path)
                .bind(parent)
                .bind(name)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }

        let rows = sqlx::query("SELECT id, path FROM ops_queue WHERE kind IN ('upload', 'download', 'mkdir') AND (path = ?1 OR path LIKE ?2 ESCAPE '\\')")
        .bind(from)
        .bind(&from_children)
        .fetch_all(&mut *tx)
        .await?;
        for row in rows {
            let id: i64 = row.try_get("id")?;
            let path: String = row.try_get("path")?;
            let Some(new_path) = relocated_path(&path, from, to) else {
                continue;
            };
            sqlx::query("UPDATE ops_queue SET path = ?1 WHERE id = ?2")
                .bind(new_path)
                .bind(id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn dequeue_op(&self) -> Result<Option<Operation>, IndexError> {
        self.dequeue_op_where(|_| true).await
    }

    /// Starts the first due operation accepted by `can_run`. It stays in the
    /// database, marked as running, until `complete_op` or `requeue_op`.
    pub async fn dequeue_op_where(
        &self,
        mut can_run: impl FnMut(&Operation) -> bool + Send,
    ) -> Result<Option<Operation>, IndexError> {
        let mut found = None;
        {
            let mut rows = sqlx::query(
                "SELECT id, kind, path, payload, attempt, retry_at, priority
                 FROM ops_queue
                 WHERE in_progress = 0
                    AND (retry_at IS NULL OR retry_at <= CAST(strftime('%s','now') AS INTEGER))
                    AND NOT EXISTS (
                        SELECT 1 FROM ops_queue
                        WHERE kind = 'move'
                            AND retry_at > CAST(strftime('%s','now') AS INTEGER)
                    )
                 ORDER BY priority DESC, id ASC",
            )
            .fetch(&self.pool);
            while let Some(row) = rows.try_next().await? {
                let kind: String = row.try_get("kind")?;
                let operation = Operation {
                    kind: parse_operation_kind(&kind)?,
                    path: row.try_get("path")?,
                    payload: row.try_get("payload")?,
                    attempt: row.try_get("attempt")?,
                    retry_at: row.try_get("retry_at")?,
                    priority: row.try_get("priority")?,
                };
                if can_run(&operation) {
                    let id: i64 = row.try_get("id")?;
                    found = Some((id, operation));
                    break;
                }
            }
        }
        let Some((id, operation)) = found else {
            return Ok(None);
        };
        sqlx::query("UPDATE ops_queue SET in_progress = 1 WHERE id = ?1")
            .bind(id)
            .execute(&self.pool)
            .await?;
        Ok(Some(operation))
    }

    pub async fn has_ready_op(&self) -> Result<bool, IndexError> {
        let row = sqlx::query(
            "SELECT 1
             FROM ops_queue
             WHERE in_progress = 1
                OR retry_at IS NULL
                OR retry_at <= CAST(strftime('%s','now') AS INTEGER)
             LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.is_some())
    }

    pub async fn record_conflict(
        &self,
        path: &str,
        renamed_local: &str,
        created: i64,
        reason: &str,
    ) -> Result<i64, IndexError> {
        let result = sqlx::query(
            "INSERT INTO conflicts (path, renamed_local, created, reason) VALUES (?1, ?2, ?3, ?4)",
        )
        .bind(path)
        .bind(renamed_local)
        .bind(created)
        .bind(reason)
        .execute(&self.pool)
        .await?;

        Ok(result.last_insert_rowid())
    }

    pub async fn list_conflicts(&self) -> Result<Vec<ConflictRecord>, IndexError> {
        let rows = sqlx::query(
            "SELECT id, path, renamed_local, created, reason FROM conflicts ORDER BY id ASC",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(ConflictRecord {
                id: row.try_get("id")?,
                path: row.try_get("path")?,
                renamed_local: row.try_get("renamed_local")?,
                created: row.try_get("created")?,
                reason: row.try_get("reason")?,
            });
        }
        Ok(out)
    }
}

fn tree_entry_from_row(row: &SqliteRow) -> Result<TreeEntry, IndexError> {
    let item_type: String = row.try_get("item_type")?;
    let state: Option<String> = row.try_get("state")?;
    let has_local = row.try_get::<Option<i64>, _>("local_id")?.is_some();
    Ok(TreeEntry {
        item: ItemRecord {
            id: row.try_get("id")?,
            path: row.try_get("path")?,
            parent_path: row.try_get("parent_path")?,
            name: row.try_get("name")?,
            item_type: ItemType::parse(&item_type)?,
            size: row.try_get("size")?,
            modified: row.try_get("modified")?,
            hash: row.try_get("hash")?,
            resource_id: row.try_get("resource_id")?,
            last_synced_hash: row.try_get("last_synced_hash")?,
            last_synced_modified: row.try_get("last_synced_modified")?,
        },
        state: state.as_deref().map(FileState::parse).transpose()?,
        dirty: row.try_get::<Option<i64>, _>("dirty")?.unwrap_or(0) != 0,
        pinned: row.try_get::<Option<i64>, _>("pinned")?.unwrap_or(0) != 0,
        local: if has_local {
            Some(LocalFile {
                size: row.try_get("local_size")?,
                modified_ns: row.try_get("modified_ns")?,
                inode: row.try_get("inode")?,
                created_ns: row.try_get("created_ns")?,
                hash: row.try_get("local_hash")?,
            })
        } else {
            None
        },
    })
}
