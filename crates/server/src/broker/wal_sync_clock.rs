use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Lock-free copy of the WAL's last fsync time.
///
/// Callers check it before sending a `FlushDue` request, so the common case of
/// "no fsync due yet" costs no WAL thread round trip. The copy is only updated
/// by the WAL and fsync threads and can lag behind it. A lagging copy makes the check too
/// eager, which sends an extra no-op request, but it never hides a due fsync.
pub(super) struct SyncClock {
    base: Instant,
    interval: Duration,
    last_sync_offset_ns: AtomicU64,
}

impl SyncClock {
    pub(super) fn new(last_sync: Instant, interval: Duration) -> Self {
        Self {
            base: last_sync,
            interval,
            last_sync_offset_ns: AtomicU64::new(0),
        }
    }

    pub(super) fn record_sync(&self, last_sync: Instant) {
        let offset = last_sync.saturating_duration_since(self.base).as_nanos() as u64;
        // Never move backwards: the WAL thread and the fsync thread both report
        // syncs, and a late report of an older one must not hide a newer one.
        self.last_sync_offset_ns.fetch_max(offset, Ordering::AcqRel);
    }

    pub(super) fn sync_due(&self) -> bool {
        let now = Instant::now()
            .saturating_duration_since(self.base)
            .as_nanos() as u64;
        let last = self.last_sync_offset_ns.load(Ordering::Acquire);
        now.saturating_sub(last) >= self.interval.as_nanos() as u64
    }
}
