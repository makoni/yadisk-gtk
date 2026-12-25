use std::borrow::Cow;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use thiserror::Error;

/// The longest file name on Linux.
pub const MAX_NAME_BYTES: usize = 255;

#[derive(Debug, Error)]
pub enum PathError {
    #[error("remote path is empty")]
    Empty,
    #[error("remote path contains unsupported component")]
    UnsupportedComponent,
}

pub fn cache_path_for(cache_root: &Path, remote_path: &str) -> Result<PathBuf, PathError> {
    if remote_path.is_empty() {
        return Err(PathError::Empty);
    }

    // Remote paths are POSIX-like ("/Docs/A.txt"); map them under cache_root.
    let mut out = cache_root.to_path_buf();
    for component in Path::new(remote_path).components() {
        match component {
            Component::Normal(part) => out.push(cache_name(part)),
            Component::RootDir => continue,
            Component::CurDir => continue,
            Component::ParentDir | Component::Prefix(_) => {
                return Err(PathError::UnsupportedComponent);
            }
        }
    }
    Ok(out)
}

/// The cloud allows names of 255 characters, Linux only 255 bytes.
fn cache_name(name: &OsStr) -> Cow<'_, OsStr> {
    let bytes = name.as_bytes();
    if bytes.len() <= MAX_NAME_BYTES {
        return Cow::Borrowed(name);
    }
    let shown = String::from_utf8_lossy(&bytes[..200]);
    let hash = md5::compute(bytes);
    Cow::Owned(format!("{}-{hash:x}", shown.trim_end_matches('\u{fffd}')).into())
}

/// Names of unfinished copies made by the daemon itself.
pub const PARTIAL_COPY_PREFIX: &str = ".yadisk-partial-";

pub fn is_ignored_temporary_name(name: &str) -> bool {
    name.starts_with(PARTIAL_COPY_PREFIX)
        || name.starts_with(".goutputstream-")
        || name.starts_with(".~lock.") && name.ends_with('#')
        || name.starts_with(".#")
        || name.starts_with("~$")
        || name.starts_with(".nfs")
        || name.ends_with(".swp")
        || name.ends_with(".swo")
        || name.ends_with(".swx")
        || name.ends_with('~')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_remote_path_under_cache_root() {
        let root = PathBuf::from("/cache");
        let mapped = cache_path_for(&root, "/Docs/A.txt").unwrap();
        assert_eq!(mapped, PathBuf::from("/cache/Docs/A.txt"));
    }

    #[test]
    fn long_names_fit_into_the_file_system() {
        let dir = tempfile::tempdir().unwrap();
        let names = ["я".repeat(255), format!("{}ю", "я".repeat(254))];
        let paths = names.map(|name| cache_path_for(dir.path(), &format!("/{name}")).unwrap());
        assert_ne!(paths[0], paths[1]);
        std::fs::write(&paths[0], b"content").unwrap();
    }

    #[test]
    fn rejects_parent_dir() {
        let root = PathBuf::from("/cache");
        assert!(matches!(
            cache_path_for(&root, "../secret"),
            Err(PathError::UnsupportedComponent)
        ));
    }
}
