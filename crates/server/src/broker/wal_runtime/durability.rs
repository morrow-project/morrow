use super::super::*;
use super::WalRuntime;
use super::command::Reply;

pub(super) struct FlushCoordinator {
    pub(super) state: tokio::sync::Mutex<FlushState>,
}

pub(super) struct FlushState {
    pub(super) running: bool,
    pub(super) waiters: Vec<tokio::sync::oneshot::Sender<Result<()>>>,
}

impl WalRuntime {
    /// Start a periodic fsync if one is due, without waiting for it. Hot paths
    /// use this: an acknowledgement never depends on the periodic sync, and waiting
    /// for it would add an fsync to the publish's latency.
    ///
    /// The kick is best-effort. When the WAL queue is full it is dropped rather
    /// than parked on a blocking thread: a full queue means the WAL thread is busy,
    /// and the next ack or the maintenance tick will ask again. A failed sync is
    /// reported through `sync_failed`, not to the caller.
    pub(in crate::broker) fn kick_flush_due(&self) {
        if !self.sync_clock.sync_due() || self.sync_queue.busy() {
            return;
        }
        let (reply, _outcome) = tokio::sync::oneshot::channel();
        let _ = self
            .sender
            .try_send(WalCommand::FlushDue(Reply::Async(reply)));
    }

    pub(in crate::broker) async fn flush(&self) -> Result<()> {
        self.request_async(WalCommand::Flush).await
    }

    /// Join concurrent durability requests into one WAL barrier. The first
    /// caller opens a commit epoch; arrivals during the configured interval
    /// share its flush and all receive the same result.
    pub(in crate::broker) async fn flush_grouped(&self, interval: Duration) -> Result<()> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let start_worker = {
            let mut state = self.flush_coordinator.state.lock().await;
            state.waiters.push(sender);
            if state.running {
                false
            } else {
                state.running = true;
                true
            }
        };
        if start_worker {
            let runtime = self.clone();
            let coordinator = self.flush_coordinator.clone();
            tokio::spawn(async move {
                tokio::time::sleep(interval).await;
                let result = runtime.flush().await;
                let mut state = coordinator.state.lock().await;
                state.running = false;
                for waiter in state.waiters.drain(..) {
                    let outcome = match &result {
                        Ok(()) => Ok(()),
                        Err(error) => Err(BrokerError::msg(error.to_string())),
                    };
                    let _ = waiter.send(outcome);
                }
            });
        }
        receiver
            .await
            .map_err(|_| BrokerError::msg("WAL group-commit coordinator stopped"))?
    }

    /// Join concurrent high-durability partition flushes into one physical
    /// barrier. The whole partition log set is flushed once for the group;
    /// callers still await the same durability boundary individually.
    pub(in crate::broker) async fn flush_partitions_grouped(
        &self,
        partition_logs: Arc<crate::partition_log::PartitionLogSet>,
        stream: String,
        partition: crate::stream::PartitionId,
        interval: Duration,
    ) -> Result<()> {
        let key = format!("{stream}:{}", partition.0);
        let coordinator = {
            let mut coordinators = self.partition_flush_coordinators.lock().await;
            coordinators
                .entry(key)
                .or_insert_with(|| {
                    Arc::new(FlushCoordinator {
                        state: tokio::sync::Mutex::new(FlushState {
                            running: false,
                            waiters: Vec::new(),
                        }),
                    })
                })
                .clone()
        };
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let start_worker = {
            let mut state = coordinator.state.lock().await;
            state.waiters.push(sender);
            if state.running {
                false
            } else {
                state.running = true;
                true
            }
        };
        if start_worker {
            let coordinator = coordinator.clone();
            tokio::spawn(async move {
                tokio::time::sleep(interval).await;
                let result = tokio::task::spawn_blocking(move || {
                    partition_logs.flush_partition(&stream, partition)
                })
                .await
                .map_err(|err| BrokerError::with_source("partition flush worker failed", err))
                .and_then(|result| result);
                let mut state = coordinator.state.lock().await;
                state.running = false;
                for waiter in state.waiters.drain(..) {
                    let outcome = match &result {
                        Ok(()) => Ok(()),
                        Err(error) => Err(BrokerError::msg(error.to_string())),
                    };
                    let _ = waiter.send(outcome);
                }
            });
        }
        receiver
            .await
            .map_err(|_| BrokerError::msg("partition group-commit coordinator stopped"))?
    }
}
