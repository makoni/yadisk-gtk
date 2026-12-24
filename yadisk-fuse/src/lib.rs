//! Shows the sync index as a file system.
//!
//! Folders are read straight from the index. Every change goes through the
//! daemon, which alone knows what is being transferred at the moment.

#[cfg(feature = "fuse-mount")]
pub mod fs;
pub mod inodes;
