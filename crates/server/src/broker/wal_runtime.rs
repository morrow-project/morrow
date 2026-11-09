use super::*;
use crate::wal::GroupStateRecord;
use std::collections::HashMap;
use std::sync::mpsc::{self, SyncSender};

mod append;
mod command;
mod durability;
mod worker;

pub(super) use self::command::{DeliveryBatchEntry, PartitionReply, WalCommand};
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
        std::thread::Builder::new()
            .name("morrow-wal".to_string())
            .spawn(move || wal_worker(wal, receiver, worker_clock))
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
        }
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
        let runtime = self.clone();
        tokio::task::spawn_blocking(move || {
            runtime.request(|response| WalCommand::Checkpoint {
                messages,
                consumers,
                dead_letters,
                producer_sequences,
                groups,
                response,
            })
        })
        .await
        .map_err(|err| BrokerError::with_source("WAL worker join failed", err))?
    }

    pub(super) fn status(&self, retained_message_count: usize, consumer_count: usize) -> WalStatus {
        self.request(|response| WalCommand::Status {
            retained_message_count,
            consumer_count,
            response,
        })
        .expect("WAL worker stopped while broker is running")
    }

    fn request<T>(&self, command: impl FnOnce(mpsc::Sender<Result<T>>) -> WalCommand) -> Result<T> {
        let (response, result) = mpsc::channel();
        self.sender
            .send(command(response))
            .map_err(|_| BrokerError::msg("WAL worker stopped"))?;
        result
            .recv()
            .map_err(|_| BrokerError::msg("WAL worker dropped response"))?
    }

    async fn request_async<T, F>(&self, command: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(mpsc::Sender<Result<T>>) -> WalCommand + Send + 'static,
    {
        let runtime = self.clone();
        tokio::task::spawn_blocking(move || runtime.request(command))
            .await
            .map_err(|err| BrokerError::with_source("WAL request worker failed", err))?
    }
}
