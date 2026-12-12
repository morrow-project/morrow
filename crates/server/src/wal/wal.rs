use super::*;

impl Wal {
    #[cfg(test)]
    pub(super) fn write_publish(&mut self, record: &PublishRecord) -> Result<()> {
        self.append_record(KIND_PUBLISH, &publish_body(record)?)
    }

    pub(super) fn write_delivery_attempt(&mut self, record: &DeliveryAttemptRecord) -> Result<()> {
        self.append_record(KIND_DELIVERY_ATTEMPT, &delivery_attempt_body(record)?)
    }

    pub(super) fn append_record(&mut self, kind: u8, body: &[u8]) -> Result<()> {
        let protected = protect_body(kind, body, self.encryption.as_ref())?;
        let bytes = record_size(&protected)?;
        self.rotate_if_needed(bytes)?;
        write_record_to(&mut self.file, kind, &protected)
            .with_context(|| format!("appending WAL record to {}", self.active_path.display()))?;
        self.active_bytes += bytes;
        Ok(())
    }

    pub(super) fn rotate_if_needed(&mut self, next_record_bytes: u64) -> Result<()> {
        if self.active_bytes > SEGMENT_HEADER_LEN
            && self.active_bytes + next_record_bytes > self.segment_bytes
        {
            self.flush()?;
            self.sealed_segments.push(SegmentInfo {
                id: self.active_segment_id,
                path: self.active_path.clone(),
                bytes: self.active_bytes,
            });
            self.active_segment_id += 1;
            self.active_path = segment_path(&self.dir, self.active_segment_id);
            self.file = create_segment(&self.active_path)?;
            self.active_bytes = SEGMENT_HEADER_LEN;
            self.metrics.rotations += 1;
            fsync_dir(&self.dir)?;
        }
        Ok(())
    }

    pub(super) fn total_wal_bytes(&self) -> u64 {
        self.active_bytes
            + self
                .sealed_segments
                .iter()
                .map(|segment| segment.bytes)
                .sum::<u64>()
    }
}
