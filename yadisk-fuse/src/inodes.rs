//! Inode numbers for index paths.

use std::collections::HashMap;

pub const ROOT_INODE: u64 = 1;
const MAX_UNREFERENCED: usize = 100_000;

struct Inode {
    /// `None` after the file was deleted while still in use.
    path: Option<String>,
    refs: u64,
    last_used: u64,
}

/// A number stays with its file when the file is renamed.
pub struct InodeMap {
    next: u64,
    clock: u64,
    limit: usize,
    by_path: HashMap<String, u64>,
    inodes: HashMap<u64, Inode>,
}

impl InodeMap {
    pub fn new(root: &str) -> Self {
        let mut map = Self {
            next: ROOT_INODE,
            clock: 0,
            limit: MAX_UNREFERENCED,
            by_path: HashMap::new(),
            inodes: HashMap::new(),
        };
        map.acquire(root);
        map
    }

    /// The number for a path that is only mentioned, not kept by anybody yet.
    pub fn number_for(&mut self, path: &str) -> u64 {
        self.clock += 1;
        if let Some(ino) = self.by_path.get(path).copied() {
            if let Some(inode) = self.inodes.get_mut(&ino) {
                inode.last_used = self.clock;
            }
            return ino;
        }
        let ino = self.next;
        self.next += 1;
        self.by_path.insert(path.to_string(), ino);
        self.inodes.insert(
            ino,
            Inode {
                path: Some(path.to_string()),
                refs: 0,
                last_used: self.clock,
            },
        );
        self.drop_oldest_unreferenced(ino);
        ino
    }

    pub fn acquire(&mut self, path: &str) -> u64 {
        let ino = self.number_for(path);
        self.acquire_number(ino);
        ino
    }

    pub fn acquire_number(&mut self, ino: u64) {
        if let Some(inode) = self.inodes.get_mut(&ino) {
            inode.refs += 1;
        }
    }

    pub fn release(&mut self, ino: u64, count: u64) {
        if ino == ROOT_INODE {
            return;
        }
        let Some(inode) = self.inodes.get_mut(&ino) else {
            return;
        };
        inode.refs = inode.refs.saturating_sub(count);
        if inode.refs == 0 {
            self.remove(ino);
        }
    }

    pub fn path(&self, ino: u64) -> Option<String> {
        self.inodes.get(&ino)?.path.clone()
    }

    pub fn find(&self, path: &str) -> Option<u64> {
        self.by_path.get(path).copied()
    }

    /// The path is gone, whoever still uses the file keeps its number.
    pub fn unlink(&mut self, path: &str) {
        for (ino, path) in self.tree(path) {
            self.by_path.remove(&path);
            if let Some(inode) = self.inodes.get_mut(&ino) {
                inode.path = None;
                if inode.refs == 0 {
                    self.inodes.remove(&ino);
                }
            }
        }
    }

    pub fn rename(&mut self, from: &str, to: &str) {
        self.unlink(to);
        for (ino, path) in self.tree(from) {
            self.by_path.remove(&path);
            let path = format!("{to}{}", &path[from.len()..]);
            if let Some(inode) = self.inodes.get_mut(&ino) {
                inode.path = Some(path.clone());
            }
            self.by_path.insert(path, ino);
        }
    }

    fn tree(&self, path: &str) -> Vec<(u64, String)> {
        self.by_path
            .iter()
            .filter(|(known, _)| {
                known
                    .strip_prefix(path)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
            })
            .map(|(known, ino)| (*ino, known.clone()))
            .collect()
    }

    fn remove(&mut self, ino: u64) {
        if let Some(path) = self.inodes.remove(&ino).and_then(|inode| inode.path) {
            self.by_path.remove(&path);
        }
    }

    fn drop_oldest_unreferenced(&mut self, keep: u64) {
        if self.inodes.len() <= self.limit {
            return;
        }
        let mut unused: Vec<(u64, u64)> = self
            .inodes
            .iter()
            .filter(|(ino, inode)| inode.refs == 0 && **ino != keep)
            .map(|(ino, inode)| (inode.last_used, *ino))
            .collect();
        unused.sort_unstable();
        // More than necessary, so that this does not happen for every new path.
        let excess = self.inodes.len() - self.limit + self.limit / 10;
        for (_, ino) in unused.into_iter().take(excess) {
            self.remove(ino);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn number_follows_a_renamed_tree() {
        let mut map = InodeMap::new("disk:");
        let dir = map.acquire("disk:/a");
        let file = map.acquire("disk:/a/f");
        let other = map.acquire("disk:/ab");
        let replaced = map.acquire("disk:/b");
        map.rename("disk:/a", "disk:/b");
        assert_eq!(map.path(dir).as_deref(), Some("disk:/b"));
        assert_eq!(map.path(file).as_deref(), Some("disk:/b/f"));
        assert_eq!(map.path(other).as_deref(), Some("disk:/ab"));
        assert_eq!(map.path(replaced), None);
        assert_ne!(map.number_for("disk:/a"), dir);
    }

    #[test]
    fn deleted_file_in_use_does_not_share_its_number() {
        let mut map = InodeMap::new("disk:");
        let old = map.acquire("disk:/f");
        map.unlink("disk:/f");
        let new = map.acquire("disk:/f");
        assert_ne!(old, new);
        map.release(old, 1);
        assert_eq!(map.find("disk:/f"), Some(new));
        map.release(new, 1);
        assert_eq!(map.find("disk:/f"), None);
    }

    #[test]
    fn only_unreferenced_numbers_are_dropped() {
        let mut map = InodeMap::new("disk:");
        map.limit = 3;
        let kept = map.acquire("disk:/kept");
        let old = map.number_for("disk:/old");
        let new = map.number_for("disk:/new");
        assert_eq!(map.path(old), None);
        assert_eq!(map.path(new).as_deref(), Some("disk:/new"));
        assert_eq!(map.path(kept).as_deref(), Some("disk:/kept"));
        assert_eq!(map.path(ROOT_INODE).as_deref(), Some("disk:"));
    }
}
