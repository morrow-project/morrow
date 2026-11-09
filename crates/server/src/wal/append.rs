use super::*;

impl Wal {
    #[cfg(test)]
    pub fn append_publish(
        &mut self,
        subject: &str,
        reply_to: Option<&str>,
        payload: &[u8],
    ) -> Result<PublishRecord> {
        self.append_publish_with_stream(None, subject, reply_to, payload)
    }

    #[cfg(test)]
    pub fn append_stream_publish(
        &mut self,
        stream: &str,
        subject: &str,
        reply_to: Option<&str>,
        payload: &[u8],
    ) -> Result<PublishRecord> {
        self.append_publish_with_stream(Some(stream), subject, reply_to, payload)
    }

    #[cfg(test)]
    fn append_publish_with_stream(
        &mut self,
        stream: Option<&str>,
        subject: &str,
        reply_to: Option<&str>,
        payload: &[u8],
    ) -> Result<PublishRecord> {
        let seq = self.next_seq;
        self.next_seq += 1;

        let record = PublishRecord {
            seq,
            namespace: crate::partition_log::DEFAULT_NAMESPACE.to_string(),
            stream: stream.map(str::to_string),
            partition: None,
            offset: None,
            subject: subject.to_string(),
            key: None,
            headers: Vec::new(),
            timestamp_ms: 0,
            reply_to: reply_to.map(str::to_string),
            payload: payload.to_vec(),
            partitioning_epoch: 0,
            leader_epoch: 0,
        };
        self.write_publish(&record)?;
        Ok(record)
    }

    pub fn append_consumer_upsert(&mut self, record: &ConsumerRecord) -> Result<()> {
        self.append_record(KIND_CONSUMER_UPSERT, &consumer_upsert_body(record)?)
    }

    pub fn append_partition_append(&mut self, record: &PartitionAppendRecord) -> Result<()> {
        self.next_seq = self.next_seq.max(record.seq.saturating_add(1));
        self.append_record(KIND_PARTITION_APPEND, &partition_append_body(record)?)
    }

    /// Append a bounded partition batch with one contiguous write per segment.
    /// Rotation is still checked record-by-record so segment limits and replay
    /// framing remain identical to unbatched appends.
    pub fn append_partition_append_batch(
        &mut self,
        records: &[PartitionAppendRecord],
    ) -> Result<()> {
        let mut encoded = Vec::with_capacity(records.len());
        for record in records {
            self.next_seq = self.next_seq.max(record.seq.saturating_add(1));
            let body = partition_append_body(record)?;
            let protected = protect_body(KIND_PARTITION_APPEND, &body, self.encryption.as_ref())?;
            let bytes = record_size(&protected)?;
            encoded.push((protected, bytes));
        }
        let mut pending = Vec::new();
        let mut pending_bytes = 0u64;
        for (protected, bytes) in encoded {
            if self.active_bytes > SEGMENT_HEADER_LEN
                && self.active_bytes + bytes > self.segment_bytes
            {
                if !pending.is_empty() {
                    self.file.write_all(&pending).with_context(|| {
                        format!("appending WAL batch to {}", self.active_path.display())
                    })?;
                    self.active_bytes += pending_bytes;
                    pending.clear();
                    pending_bytes = 0;
                }
                self.rotate_if_needed(bytes)?;
            }
            let record_bytes = encode_record(KIND_PARTITION_APPEND, &protected)?;
            pending_bytes = pending_bytes.saturating_add(bytes);
            pending.extend_from_slice(&record_bytes);
        }
        if !pending.is_empty() {
            self.file.write_all(&pending).with_context(|| {
                format!("appending WAL batch to {}", self.active_path.display())
            })?;
            self.active_bytes += pending_bytes;
        }
        Ok(())
    }

    pub(crate) fn note_partition_append_batch(&mut self, records: u64, bytes: u64) {
        self.note_partition_append_batch_timing(records, bytes, 0);
    }

    pub(crate) fn note_partition_append_batch_timing(
        &mut self,
        records: u64,
        bytes: u64,
        wait_us: u64,
    ) {
        self.metrics.partition_append_batches =
            self.metrics.partition_append_batches.saturating_add(1);
        self.metrics.partition_append_records = self
            .metrics
            .partition_append_records
            .saturating_add(records);
        self.metrics.partition_append_bytes =
            self.metrics.partition_append_bytes.saturating_add(bytes);
        self.metrics.partition_append_batch_max_records =
            self.metrics.partition_append_batch_max_records.max(records);
        self.metrics.partition_append_batch_max_bytes =
            self.metrics.partition_append_batch_max_bytes.max(bytes);
        self.metrics.partition_append_batch_wait_us =
            self.metrics.partition_append_batch_wait_us.max(wait_us);
    }

    pub fn append_consumer_cursor(&mut self, record: &ConsumerCursorRecord) -> Result<()> {
        self.append_record(KIND_CONSUMER_CURSOR, &consumer_cursor_body(record)?)
    }

    pub fn append_consumer_cursor_delta(
        &mut self,
        record: &ConsumerCursorDeltaRecord,
    ) -> Result<()> {
        self.append_record(
            KIND_CONSUMER_CURSOR_DELTA,
            &consumer_cursor_delta_body(record)?,
        )
    }

    pub fn append_consumer_delete(&mut self, consumer_id: &str) -> Result<()> {
        self.append_record(
            KIND_CONSUMER_DELETE,
            &consumer_delete_body(&ConsumerDeleteRecord {
                consumer_id: consumer_id.to_string(),
            })?,
        )
    }

    pub fn append_delivery_attempt(
        &mut self,
        seq: u64,
        consumer_id: &str,
        deadline_ms: u64,
        attempt: u32,
    ) -> Result<DeliveryAttemptRecord> {
        let delivery_id = self.next_delivery_id;
        self.next_delivery_id += 1;
        let record = DeliveryAttemptRecord {
            seq,
            consumer_id: consumer_id.to_string(),
            delivery_id,
            deadline_ms,
            attempt,
            retry_waiting: false,
        };
        self.write_delivery_attempt(&record)?;
        Ok(record)
    }

    pub fn append_delivery_lease(&mut self, record: &DeliveryAttemptRecord) -> Result<()> {
        self.write_delivery_attempt(record)
    }

    pub fn append_ack(
        &mut self,
        seq: u64,
        consumer_id: &str,
        delivery_id: u64,
    ) -> Result<AckRecord> {
        let record = AckRecord {
            seq,
            consumer_id: consumer_id.to_string(),
            delivery_id,
        };
        self.append_record(KIND_ACK, &ack_body(&record)?)?;
        Ok(record)
    }

    pub fn append_dead_letter(&mut self, record: &DeadLetterRecord) -> Result<()> {
        self.append_record(KIND_DEAD_LETTER, &dead_letter_body(record)?)
    }

    pub fn purge_dead_letter(&mut self, id: u64) -> Result<()> {
        self.append_record(
            KIND_DEAD_LETTER_PURGE,
            &dead_letter_purge_body(&DeadLetterPurgeRecord { id })?,
        )
    }

    pub fn append_producer_sequence(&mut self, record: &ProducerSequenceRecord) -> Result<()> {
        self.append_record(KIND_PRODUCER_SEQUENCE, &producer_sequence_body(record)?)
    }

    pub fn append_group_state(
        &mut self,
        group: &str,
        record: &crate::consumer_group::GroupRecord,
    ) -> Result<()> {
        self.append_record(
            KIND_GROUP_STATE,
            &group_state_body(&(group.to_string(), record.clone()))?,
        )
    }
}
