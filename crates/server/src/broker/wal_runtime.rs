use super::*;
use crate::wal::GroupStateRecord;
use std::collections::HashMap;
use std::sync::mpsc::{self, SyncSender};

mod append;
mod command;
mod durability;
pub(in crate::broker) mod fsync;
mod worker;

pub(super) use self::command::{DeliveryBatchEntry, Reply, WalCommand};
use self::durability::{FlushCoordinator, FlushState};
use self::worker::wal_worker;
use super::wal_sync_clock::SyncClock;

const WAL_QUEUE_CAPACITY: usize = 128;

#[derive(Clone)]
pub(super) struct WalRuntime {
    sender: SyncSender<WalCommand>,
    next_publish_seq: Arc<AtomicU64>,
    flush_coordinator: Arc<FlushCoordinator>,
    partition_flush_coordinators: Arc<tokio::sync::Mutex<HashMap<String, Arc<FlushCoordinator>>>>,
    sync_clock: Arc<SyncClock>,
    sync_queue: Arc<fsync::SyncQueue>,
    last_fsync_ms: Arc<AtomicU64>,
    sync_failed: Arc<std::sync::atomic::AtomicBool>,
}

impl WalRuntime {
    pub(super) fn new(wal: Wal) -> Self {
        let next_publish_seq = wal.next_publish_seq();
        let sync_clock = Arc::new(SyncClock::new(
            wal.last_sync_instant(),
            wal.fsync_interval(),
        ));
        let (sender, receiver) = mpsc::sync_channel(WAL_QUEUE_CAPACITY);
        let worker_clock = sync_clock.clone();
        let last_fsync_ms = Arc::new(AtomicU64::new(0));
        let sync_queue = Arc::new(fsync::SyncQueue::default());
        let fsync_queue = sync_queue.clone();
        let worker_queue = sync_queue.clone();
        let fsync_last_ms = last_fsync_ms.clone();
        let fsync_clock = sync_clock.clone();
        let sync_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fsync_failed = sync_failed.clone();
        std::thread::Builder::new()
            .name("morrow-wal-fsync".to_string())
            .spawn(move || {
                fsync::fsync_worker(fsync_queue, fsync_last_ms, fsync_clock, fsync_failed)
            })
            .expect("spawning WAL fsync worker");
        std::thread::Builder::new()
            .name("morrow-wal".to_string())
            .spawn(move || wal_worker(wal, receiver, worker_clock, worker_queue))
            .expect("spawning WAL worker");
        Self {
            sender,
            next_publish_seq: Arc::new(AtomicU64::new(next_publish_seq)),
            flush_coordinator: Arc::new(FlushCoordinator {
                state: tokio::sync::Mutex::new(FlushState {
                    running: false,
                    waiters: Vec::new(),
                }),
            }),
            partition_flush_coordinators: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            sync_clock,
            sync_queue,
            last_fsync_ms,
            sync_failed,
        }
    }

    /// Whether any WAL fsync has failed since startup. Latched: callers that
    /// kick a periodic sync never see its outcome, so health reports it instead.
    pub(super) fn sync_failed(&self) -> bool {
        self.sync_failed.load(Ordering::Relaxed)
    }

    pub(super) fn reserve_publish_seq(&self) -> u64 {
        self.next_publish_seq.fetch_add(1, Ordering::Relaxed)
    }

    pub(super) async fn checkpoint(
        &self,
        messages: Vec<PublishRecord>,
        consumers: Vec<ReplayedConsumer>,
        dead_letters: Vec<DeadLetterRecord>,
        producer_sequences: Vec<ProducerSequenceRecord>,
        groups: Vec<GroupStateRecord>,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::Checkpoint {
            messages,
            consumers,
            dead_letters,
            producer_sequences,
            groups,
            response,
        })
        .await
    }

    pub(super) fn status(&self, retained_message_count: usize, consumer_count: usize) -> WalStatus {
        let mut status = self
            .request(|response| WalCommand::Status {
                retained_message_count,
                consumer_count,
                response,
            })
            .expect("WAL worker stopped while broker is running");
        // Fsyncs run on their own thread, which records the duration here.
        status.last_fsync_duration_ms = self.last_fsync_ms.load(Ordering::Relaxed);
        status
    }

    /// Send a command and wait for its reply on the current thread.
    fn request<T>(&self, command: impl FnOnce(Reply<T>) -> WalCommand) -> Result<T> {
        let (response, result) = mpsc::channel();
        self.sender
            .send(command(Reply::Blocking(response)))
            .map_err(|_| BrokerError::msg("WAL worker stopped"))?;
        result
            .recv()
            .map_err(|_| BrokerError::msg("WAL worker dropped response"))?
    }

    /// Send a command and await its reply without holding a thread. The send
    /// usually succeeds without blocking. It falls back to a blocking task only
    /// when the queue is full.
    async fn request_async<T>(&self, command: impl FnOnce(Reply<T>) -> WalCommand) -> Result<T> {
        let (reply, outcome) = tokio::sync::oneshot::channel();
        let command = command(Reply::Async(reply));
        match self.sender.try_send(command) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(command)) => {
                let sender = self.sender.clone();
                tokio::task::spawn_blocking(move || sender.send(command))
                    .await
                    .map_err(|err| BrokerError::with_source("WAL request worker failed", err))?
                    .map_err(|_| BrokerError::msg("WAL worker stopped"))?;
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                return Err(BrokerError::msg("WAL worker stopped"));
            }
        }
        outcome
            .await
            .map_err(|_| BrokerError::msg("WAL worker dropped response"))?
    }
}
