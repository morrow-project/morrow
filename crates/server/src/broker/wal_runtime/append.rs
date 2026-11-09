use super::super::wal_append_batch::{
    MAX_PARTITION_APPEND_BATCH_BYTES, MAX_PARTITION_APPEND_BATCH_RECORDS,
};
use super::super::*;
use super::WalRuntime;
use super::command::*;

impl WalRuntime {
    pub(in crate::broker) fn append_partition_append(
        &self,
        record: &PartitionAppendRecord,
    ) -> Result<()> {
        self.request(|response| {
            WalCommand::PartitionAppend(record.clone(), PartitionReply::Blocking(response))
        })
    }

    /// Queue a partition reference without waiting for its outcome. Call it from
    /// a blocking thread: the queue can be full, and the send then blocks.
    /// Await the receiver to learn whether the reference was written.
    pub(in crate::broker) fn enqueue_partition_append(
        &self,
        record: PartitionAppendRecord,
    ) -> Result<tokio::sync::oneshot::Receiver<Result<()>>> {
        let (reply, receiver) = tokio::sync::oneshot::channel();
        self.sender
            .send(WalCommand::PartitionAppend(
                record,
                PartitionReply::Async(reply),
            ))
            .map_err(|_| BrokerError::msg("WAL worker stopped"))?;
        Ok(receiver)
    }

    pub(in crate::broker) fn append_partition_append_batch(
        &self,
        records: Vec<PartitionAppendRecord>,
    ) -> Result<()> {
        crate::broker_ensure!(
            !records.is_empty() && records.len() <= MAX_PARTITION_APPEND_BATCH_RECORDS,
            "partition append batch is outside the supported bound"
        );
        let encoded_bytes = records
            .iter()
            .map(|record| {
                record.stream.len() + record.subject.len() + std::mem::size_of::<u64>() * 2
            })
            .sum::<usize>();
        crate::broker_ensure!(
            encoded_bytes <= MAX_PARTITION_APPEND_BATCH_BYTES,
            "partition append batch bytes exceed the supported bound"
        );
        self.request(|response| WalCommand::PartitionAppendBatch(records, response))
    }

    /// Async callers use these adapters so bounded queue backpressure and WAL
    /// response waits never block a Tokio worker. The synchronous methods are
    /// retained for startup/recovery code that is not running on an async
    /// executor.
    pub(in crate::broker) fn append_consumer_upsert(&self, record: &ConsumerRecord) -> Result<()> {
        self.request(|response| WalCommand::ConsumerUpsert(record.clone(), response))
    }

    pub(in crate::broker) async fn append_consumer_upsert_async(
        &self,
        record: ConsumerRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::ConsumerUpsert(record, response))
            .await
    }

    pub(in crate::broker) fn append_consumer_cursor(
        &self,
        record: &ConsumerCursorRecord,
    ) -> Result<()> {
        self.request(|response| WalCommand::ConsumerCursor(record.clone(), response))
    }

    pub(in crate::broker) fn append_consumer_cursor_delta(
        &self,
        record: &ConsumerCursorDeltaRecord,
    ) -> Result<()> {
        self.request(|response| WalCommand::ConsumerCursorDelta(record.clone(), response))
    }

    pub(in crate::broker) async fn append_consumer_cursor_async(
        &self,
        record: ConsumerCursorRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::ConsumerCursor(record, response))
            .await
    }

    pub(in crate::broker) fn append_consumer_delete(&self, consumer_id: &str) -> Result<()> {
        self.request(|response| WalCommand::ConsumerDelete(consumer_id.to_string(), response))
    }

    pub(in crate::broker) async fn append_consumer_delete_async(
        &self,
        consumer_id: String,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::ConsumerDelete(consumer_id, response))
            .await
    }

    pub(in crate::broker) fn append_delivery_attempt(
        &self,
        seq: u64,
        consumer_id: &str,
        deadline_ms: u64,
        attempt: u32,
    ) -> Result<DeliveryAttemptRecord> {
        self.request(|response| WalCommand::DeliveryAttempt {
            seq,
            consumer_id: consumer_id.to_string(),
            deadline_ms,
            attempt,
            response,
        })
    }

    pub(in crate::broker) async fn append_delivery_attempt_async(
        &self,
        seq: u64,
        consumer_id: String,
        deadline_ms: u64,
        attempt: u32,
    ) -> Result<DeliveryAttemptRecord> {
        self.request_async(move |response| WalCommand::DeliveryAttempt {
            seq,
            consumer_id,
            deadline_ms,
            attempt,
            response,
        })
        .await
    }

    pub(in crate::broker) fn append_delivery_lease(
        &self,
        record: &DeliveryAttemptRecord,
    ) -> Result<()> {
        self.request(|response| WalCommand::DeliveryLease(record.clone(), response))
    }

    pub(in crate::broker) async fn append_delivery_lease_async(
        &self,
        record: DeliveryAttemptRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::DeliveryLease(record, response))
            .await
    }

    pub(in crate::broker) fn append_delivery_batch(
        &self,
        entries: Vec<DeliveryBatchEntry>,
    ) -> Result<Vec<DeliveryAttemptRecord>> {
        self.request(|response| WalCommand::DeliveryBatch { entries, response })
    }

    pub(in crate::broker) async fn append_delivery_batch_async(
        &self,
        entries: Vec<DeliveryBatchEntry>,
    ) -> Result<Vec<DeliveryAttemptRecord>> {
        self.request_async(move |response| WalCommand::DeliveryBatch { entries, response })
            .await
    }

    pub(in crate::broker) fn append_ack(
        &self,
        seq: u64,
        consumer_id: &str,
        delivery_id: u64,
    ) -> Result<()> {
        self.request(|response| WalCommand::Ack {
            seq,
            consumer_id: consumer_id.to_string(),
            delivery_id,
            response,
        })
    }

    pub(in crate::broker) async fn append_ack_async(
        &self,
        seq: u64,
        consumer_id: String,
        delivery_id: u64,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::Ack {
            seq,
            consumer_id,
            delivery_id,
            response,
        })
        .await
    }

    pub(in crate::broker) fn append_dead_letter(&self, record: &DeadLetterRecord) -> Result<()> {
        self.request(|response| WalCommand::DeadLetter(record.clone(), response))
    }

    pub(in crate::broker) async fn append_dead_letter_async(
        &self,
        record: DeadLetterRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::DeadLetter(record, response))
            .await
    }

    pub(in crate::broker) fn purge_dead_letter(&self, id: u64) -> Result<()> {
        self.request(|response| WalCommand::DeadLetterPurge(id, response))
    }

    pub(in crate::broker) async fn purge_dead_letter_async(&self, id: u64) -> Result<()> {
        self.request_async(move |response| WalCommand::DeadLetterPurge(id, response))
            .await
    }

    pub(in crate::broker) fn append_producer_sequence(
        &self,
        record: &ProducerSequenceRecord,
    ) -> Result<()> {
        self.request(|response| WalCommand::ProducerSequence(record.clone(), response))
    }

    pub(in crate::broker) async fn append_producer_sequence_async(
        &self,
        record: ProducerSequenceRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::ProducerSequence(record, response))
            .await
    }

    pub(in crate::broker) fn append_group_state(
        &self,
        group: &str,
        record: &crate::consumer_group::GroupRecord,
    ) -> Result<()> {
        self.request(|response| WalCommand::GroupState(group.to_string(), record.clone(), response))
    }

    pub(in crate::broker) async fn append_group_state_async(
        &self,
        group: String,
        record: crate::consumer_group::GroupRecord,
    ) -> Result<()> {
        self.request_async(move |response| WalCommand::GroupState(group, record, response))
            .await
    }
}
