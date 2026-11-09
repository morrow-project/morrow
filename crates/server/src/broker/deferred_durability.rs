use super::*;

impl Morrow {
    /// Finish durability for a committed stream publish.
    ///
    /// Acknowledged `HIGH_DURABILITY` publishes flush before they are
    /// acknowledged. Unacknowledged publishes flush once at the end of the
    /// connection's read burst, so pipelined publishers share one fsync pair
    /// instead of paying one per message.
    pub(super) async fn flush_stream_publish(
        &self,
        publisher_id: u64,
        ack: Option<&protocol::ProducerAckRequest>,
        record: &PublishRecord,
    ) -> Result<()> {
        if ack.is_none() && self.defer_publish_flush(publisher_id).await {
            return Ok(());
        }
        if ack.is_none_or(|ack| ack.level == protocol::AckLevel::HighDurability) {
            match self.hooks.durable_publish_flush_mode {
                DurablePublishFlushMode::SleepThenFlush => {
                    self.wal
                        .flush_partitions_grouped(
                            self.partition_logs.clone(),
                            record
                                .stream
                                .clone()
                                .ok_or_else(|| BrokerError::msg("durable record has no stream"))?,
                            crate::stream::PartitionId(record.partition.ok_or_else(|| {
                                BrokerError::msg("durable record has no partition")
                            })?),
                            self.config.fsync_interval(),
                        )
                        .await?;
                    self.wal.flush_grouped(self.config.fsync_interval()).await?;
                }
                #[cfg(test)]
                DurablePublishFlushMode::FlushImmediately => {
                    self.wal
                        .flush_partitions_grouped(
                            self.partition_logs.clone(),
                            record
                                .stream
                                .clone()
                                .ok_or_else(|| BrokerError::msg("durable record has no stream"))?,
                            crate::stream::PartitionId(record.partition.ok_or_else(|| {
                                BrokerError::msg("durable record has no partition")
                            })?),
                            Duration::ZERO,
                        )
                        .await?;
                    self.wal.flush_grouped(Duration::ZERO).await?;
                }
            }
        }
        Ok(())
    }

    /// Mark the publisher's connection as holding an unflushed publish.
    /// Returns false for publishers without a connection, which must flush immediately.
    async fn defer_publish_flush(&self, publisher_id: u64) -> bool {
        let mut connections = self.connections.lock().await;
        match connections.clients.get_mut(&publisher_id) {
            Some(client) => {
                client.deferred_durability = true;
                true
            }
            None => false,
        }
    }

    /// Flush the connection's deferred publishes, if any.
    pub(super) async fn flush_deferred_publishes(&self, connection_id: u64) -> Result<()> {
        let pending = {
            let mut connections = self.connections.lock().await;
            connections
                .clients
                .get_mut(&connection_id)
                .is_some_and(|client| std::mem::take(&mut client.deferred_durability))
        };
        if !pending {
            return Ok(());
        }
        let _storage_operation = self.storage_gate.read().await;
        let partition_logs = self.partition_logs.clone();
        tokio::task::spawn_blocking(move || partition_logs.flush())
            .await
            .map_err(|err| BrokerError::with_source("partition flush worker failed", err))??;
        self.wal.flush().await
    }

    /// Flush deferred publishes only when the reader has no buffered input,
    /// i.e. before the connection blocks waiting for its next command.
    pub(super) async fn flush_deferred_publishes_when_idle(
        &self,
        connection_id: u64,
        input_idle: bool,
    ) -> Result<()> {
        if input_idle {
            self.flush_deferred_publishes(connection_id).await
        } else {
            Ok(())
        }
    }
}
