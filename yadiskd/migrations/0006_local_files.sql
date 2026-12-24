-- What the daemon last saw or wrote in the sync folder. A file that differs from
-- its record was changed locally. `hash` is NULL for placeholders and folders.
CREATE TABLE local_files (
    item_id INTEGER PRIMARY KEY,
    size INTEGER NOT NULL,
    modified_ns INTEGER NOT NULL,
    inode INTEGER NOT NULL,
    created_ns INTEGER NOT NULL,
    hash TEXT,
    FOREIGN KEY(item_id) REFERENCES items(id) ON DELETE CASCADE
);

-- `last_synced_*` now describes the version whose content is stored locally.
-- Cloud-only files have none; earlier versions stored the remote version here.
UPDATE items SET last_synced_hash = NULL, last_synced_modified = NULL
WHERE item_type = 'file'
    AND id IN (SELECT item_id FROM states WHERE state = 'cloud_only' AND dirty = 0);
