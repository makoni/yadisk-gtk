//! Content on its way from the FUSE mount to the daemon. A note next to each file
//! tells what it is, so that nothing is lost if the mount stops.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

const NOTE_SUFFIX: &str = ".target";

fn note_for(staged: &Path) -> PathBuf {
    let mut name = OsString::from(staged);
    name.push(NOTE_SUFFIX);
    name.into()
}

/// Notes the path in the index. `None`: the file was deleted, but is still open.
pub fn write_note(staged: &Path, path: Option<&str>) -> std::io::Result<()> {
    std::fs::write(note_for(staged), path.unwrap_or_default())
}

pub fn remove_note(staged: &Path) {
    let _ = std::fs::remove_file(note_for(staged));
}

/// Content that was left in the folder.
pub struct Leftover {
    pub file: PathBuf,
    /// `None` if there is no note, an empty path if the file was deleted.
    pub path: Option<String>,
}

pub fn leftovers(staging: &Path) -> Vec<Leftover> {
    let Ok(entries) = std::fs::read_dir(staging) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|entry| entry.path())
        .filter(|file| {
            !file
                .file_name()
                .is_some_and(|name| name.to_string_lossy().ends_with(NOTE_SUFFIX))
        })
        .map(|file| Leftover {
            path: std::fs::read_to_string(note_for(&file)).ok(),
            file,
        })
        .collect()
}
