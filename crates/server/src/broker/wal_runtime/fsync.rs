use super::super::*;
use super::command::Reply;
use std::fs::File;
use std::sync::{Condvar, Mutex};

/// Requests for an fsync of the active WAL segment, shared by the WAL thread and
/// the fsync thread.
///
/// Requests that arrive while a sync is running queue up. The next sync serves
/// them all, so the number of fsyncs is bounded by how long one takes, not by how
/// many requests arrive. A sync covers every write made before it starts. The
/// newest handle also covers older segments, because rotation flushes a segment
/// before it moves on.
#[derive(Default)]
pub(in crate::broker) struct SyncQueue {
    state: Mutex<SyncState>,
    ready: Condvar,
}

#[derive(Default)]
struct SyncState {
    latest: Option<File>,
    waiters: Vec<Reply<()>>,
    in_flight: bool,
    closed: bool,
}

impl SyncQueue {
    /// Ask for a sync that covers every write made before this call.
    pub(in crate::broker) fn request(&self, file: File, reply: Reply<()>) {
        let mut state = self.state.lock().expect("fsync queue lock poisoned");
        state.latest = Some(file);
        state.waiters.push(reply);
        drop(state);
        self.ready.notify_one();
    }

    /// Whether a sync is running or queued. Periodic syncs wait for this to clear.
    pub(in crate::broker) fn busy(&self) -> bool {
        let state = self.state.lock().expect("fsync queue lock poisoned");
        state.in_flight || !state.waiters.is_empty()
    }

    pub(in crate::broker) fn close(&self) {
        self.state.lock().expect("fsync queue lock poisoned").closed = true;
        self.ready.notify_all();
    }
}

/// Closes the queue when the WAL thread exits, so the fsync thread can finish.
pub(super) struct CloseOnDrop(pub(super) std::sync::Arc<SyncQueue>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Runs fsyncs off the WAL thread. Appends continue while a sync is in progress.
///
/// A failed sync is logged and latches `failed`, which the health endpoint
/// reports. Callers that kicked a periodic sync do not wait for its outcome, so
/// this is the only place such a failure becomes visible.
pub(super) fn fsync_worker(
    queue: std::sync::Arc<SyncQueue>,
    last_fsync_ms: std::sync::Arc<AtomicU64>,
    sync_clock: std::sync::Arc<super::super::wal_sync_clock::SyncClock>,
    failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    run_fsync_worker(queue, last_fsync_ms, sync_clock, failed, |file: &File| {
        file.sync_data()
    });
}

pub(in crate::broker) fn run_fsync_worker(
    queue: std::sync::Arc<SyncQueue>,
    last_fsync_ms: std::sync::Arc<AtomicU64>,
    sync_clock: std::sync::Arc<super::super::wal_sync_clock::SyncClock>,
    failed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    mut sync: impl FnMut(&File) -> std::io::Result<()>,
) {
    loop {
        let (latest, waiters) = {
            let mut state = queue.state.lock().expect("fsync queue lock poisoned");
            while state.waiters.is_empty() && !state.closed {
                state = queue.ready.wait(state).expect("fsync queue lock poisoned");
            }
            if state.waiters.is_empty() {
                return;
            }
            state.in_flight = true;
            (state.latest.take(), std::mem::take(&mut state.waiters))
        };
        let started = std::time::Instant::now();
        let outcome = match latest {
            Some(file) => sync(&file).map_err(|err| err.to_string()),
            None => Err("WAL fsync request had no segment".to_string()),
        };
        last_fsync_ms.store(started.elapsed().as_millis() as u64, Ordering::Relaxed);
        if let Err(message) = &outcome {
            error!(error = %message, "WAL fsync failed");
            failed.store(true, Ordering::Relaxed);
        }
        // The next periodic sync is due one interval after this one completes.
        queue
            .state
            .lock()
            .expect("fsync queue lock poisoned")
            .in_flight = false;
        sync_clock.record_sync(std::time::Instant::now());
        for waiter in waiters {
            waiter.send(match &outcome {
                Ok(()) => Ok(()),
                Err(message) => Err(BrokerError::msg(format!("fsyncing WAL segment: {message}"))),
            });
        }
    }
}
