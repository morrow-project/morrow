use super::super::wal_runtime::fsync::{SyncQueue, run_fsync_worker};
use super::super::wal_runtime::{Reply, WalRuntime};
use super::super::wal_sync_clock::SyncClock;
use crate::error::Result;
use crate::wal::Wal;
use std::fs::File;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(5);

struct Harness {
    queue: Arc<SyncQueue>,
    clock: Arc<SyncClock>,
    failed: Arc<AtomicBool>,
    worker: JoinHandle<()>,
}

impl Harness {
    fn start(
        interval: Duration,
        sync: impl FnMut(&File) -> io::Result<()> + Send + 'static,
    ) -> Self {
        let queue = Arc::new(SyncQueue::default());
        let clock = Arc::new(SyncClock::new(Instant::now(), interval));
        let failed = Arc::new(AtomicBool::new(false));
        let worker = {
            let (queue, clock, failed) = (queue.clone(), clock.clone(), failed.clone());
            std::thread::spawn(move || {
                run_fsync_worker(queue, Arc::new(AtomicU64::new(0)), clock, failed, sync)
            })
        };
        Self {
            queue,
            clock,
            failed,
            worker,
        }
    }

    fn request(&self) -> mpsc::Receiver<Result<()>> {
        let (reply, outcome) = mpsc::channel();
        self.queue
            .request(tempfile::tempfile().unwrap(), Reply::Blocking(reply));
        outcome
    }

    fn finish(self) {
        self.queue.close();
        self.worker.join().unwrap();
    }
}

#[test]
fn requests_arriving_during_a_sync_share_the_next_one() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let counted = calls.clone();
    let harness = Harness::start(Duration::from_secs(3600), move |_| {
        if counted.fetch_add(1, Ordering::SeqCst) == 0 {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        }
        Ok(())
    });

    let first = harness.request();
    started.recv_timeout(WAIT).unwrap();
    let queued = [harness.request(), harness.request(), harness.request()];
    assert!(harness.queue.busy());
    release.send(()).unwrap();

    first.recv_timeout(WAIT).unwrap().unwrap();
    for outcome in queued {
        outcome.recv_timeout(WAIT).unwrap().unwrap();
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "three queued requests share one sync"
    );
    harness.finish();
}

#[test]
fn failed_sync_fails_every_waiter_and_latches_the_failure_flag() {
    let calls = Arc::new(AtomicUsize::new(0));
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let counted = calls.clone();
    let harness = Harness::start(Duration::from_secs(3600), move |_| {
        if counted.fetch_add(1, Ordering::SeqCst) == 0 {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            return Err(io::Error::other("disk gone"));
        }
        Ok(())
    });
    assert!(!harness.failed.load(Ordering::Relaxed));

    let first = harness.request();
    started.recv_timeout(WAIT).unwrap();
    let second = harness.request();
    release.send(()).unwrap();

    let error = first.recv_timeout(WAIT).unwrap().unwrap_err();
    assert!(error.to_string().contains("disk gone"), "{error}");
    // The second request ran after the failure and succeeds, but the flag stays set.
    second.recv_timeout(WAIT).unwrap().unwrap();
    assert!(harness.failed.load(Ordering::Relaxed));
    harness.finish();
}

#[test]
fn closing_the_queue_still_serves_waiters_already_queued() {
    let harness = Harness::start(Duration::from_secs(3600), |_| Ok(()));
    let outcome = harness.request();
    let worker = harness.worker;
    harness.queue.close();
    worker.join().unwrap();
    outcome.try_recv().unwrap().unwrap();
}

#[test]
fn queue_is_busy_only_while_a_sync_is_queued_or_running() {
    let (started_tx, started) = mpsc::channel();
    let (release, release_rx) = mpsc::channel::<()>();
    let harness = Harness::start(Duration::from_secs(3600), move |_| {
        started_tx.send(()).unwrap();
        release_rx.recv().unwrap();
        Ok(())
    });
    assert!(!harness.queue.busy());

    let outcome = harness.request();
    started.recv_timeout(WAIT).unwrap();
    assert!(harness.queue.busy());
    release.send(()).unwrap();
    outcome.recv_timeout(WAIT).unwrap().unwrap();

    assert!(!harness.queue.busy());
    harness.finish();
}

#[test]
fn completed_sync_resets_the_periodic_clock() {
    let harness = Harness::start(Duration::from_millis(20), |_| Ok(()));
    std::thread::sleep(Duration::from_millis(40));
    assert!(harness.clock.sync_due());

    harness.request().recv_timeout(WAIT).unwrap().unwrap();

    assert!(!harness.clock.sync_due());
    harness.finish();
}

#[test]
fn clock_ignores_a_late_report_of_an_older_sync() {
    let base = Instant::now();
    let clock = SyncClock::new(base, Duration::from_millis(50));
    std::thread::sleep(Duration::from_millis(60));
    assert!(clock.sync_due());

    clock.record_sync(Instant::now());
    clock.record_sync(base);

    assert!(
        !clock.sync_due(),
        "an older report must not move the clock back"
    );
}

#[test]
fn kick_flush_due_syncs_in_the_background_once_due() {
    let directory = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(directory.path(), Duration::from_millis(5), 96).unwrap();
    let runtime = WalRuntime::new(wal);
    let before = runtime.status(0, 0).flushes;

    std::thread::sleep(Duration::from_millis(20));
    runtime.kick_flush_due();

    let deadline = Instant::now() + WAIT;
    while runtime.status(0, 0).flushes == before {
        assert!(Instant::now() < deadline, "kick never produced a sync");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(!runtime.sync_failed());
}

#[test]
fn kick_flush_due_does_nothing_while_recently_synced() {
    let directory = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(directory.path(), Duration::from_secs(3600), 96).unwrap();
    let runtime = WalRuntime::new(wal);
    let before = runtime.status(0, 0).flushes;

    runtime.kick_flush_due();

    // `status` is queued behind any kicked command, so it observes its effect.
    assert_eq!(runtime.status(0, 0).flushes, before);
}
