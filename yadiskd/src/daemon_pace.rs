/// Part of the time the daemon may spend on listing the cloud.
const LISTING_SHARE: u32 = 10;
const MAX_CLOUD_PAUSE: Duration = Duration::from_secs(600);
/// A change is noticed shortly before other connections see it, and some
/// decisions need two passes in a row.
const PASSES_AFTER_CHANGE: u32 = 3;

/// The larger the disk, the less often it is listed.
fn pause_after_listing(configured: Duration, listing: Duration) -> Duration {
    configured.max((listing * (LISTING_SHARE - 1)).min(MAX_CLOUD_PAUSE))
}

/// Tells whether something that depends only on the index has to be redone.
#[derive(Default)]
struct IndexWatch {
    seen: Option<u64>,
    passes: u32,
}

impl IndexWatch {
    fn needs_pass(&mut self, changes: Option<u64>) -> bool {
        if changes.is_none() || changes != self.seen {
            self.seen = changes;
            self.passes = 0;
        }
        self.passes += 1;
        self.passes <= PASSES_AFTER_CHANGE
    }

    fn repeat(&mut self) {
        self.passes = 0;
    }
}
