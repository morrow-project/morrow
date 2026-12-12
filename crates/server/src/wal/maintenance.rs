use super::*;

impl Wal {
    pub fn flush_due(&mut self) -> Result<()> {
        if self.last_sync.elapsed() >= self.fsync_interval {
            self.flush()?;
        }
        Ok(())
    }

    pub(crate) fn last_sync_instant(&self) -> Instant {
        self.last_sync
    }

    pub(crate) fn fsync_interval(&self) -> Duration {
        self.fsync_interval
    }

    /// Issue a sync of the active segment without performing it. Returns a handle
    /// to sync on another thread. The sync covers every write made before this
    /// call. Writes made after it are not covered and need a later sync.
    pub(crate) fn begin_sync(&mut self) -> Result<File> {
        let handle = self
            .file
            .try_clone()
            .with_context(|| format!("cloning {} for fsync", self.active_path.display()))?;
        self.metrics.flushes = self.metrics.flushes.saturating_add(1);
        Ok(handle)
    }

    pub fn flush(&mut self) -> Result<()> {
        let started = Instant::now();
        self.file
            .flush()
            .with_context(|| format!("flushing {}", self.active_path.display()))?;
        self.file
            .sync_data()
            .with_context(|| format!("fsyncing {}", self.active_path.display()))?;
        self.metrics.last_fsync_duration_ms = millis_since(started);
        self.metrics.flushes = self.metrics.flushes.saturating_add(1);
        self.last_sync = Instant::now();
        Ok(())
    }

    pub fn checkpoint(
        &mut self,
        messages: impl IntoIterator<Item = PublishRecord>,
        consumers: impl IntoIterator<Item = ReplayedConsumer>,
        dead_letters: impl IntoIterator<Item = DeadLetterRecord>,
        producer_sequences: impl IntoIterator<Item = ProducerSequenceRecord>,
        groups: impl IntoIterator<Item = GroupStateRecord>,
    ) -> Result<()> {
        let started = Instant::now();
        self.flush()?;
        let next_id = self.active_segment_id + 1;
        let tmp = tmp_segment_path(&self.dir, next_id);
        let path = segment_path(&self.dir, next_id);
        let mut checkpoint_bytes = SEGMENT_HEADER_LEN;
        {
            let mut file = create_segment(&tmp)?;
            checkpoint_bytes +=
                write_compact_state(&mut file, messages, consumers, self.encryption.as_ref())?;
            for record in dead_letters {
                let body = dead_letter_body(&record)?;
                checkpoint_bytes += write_protected_record_to(
                    &mut file,
                    KIND_DEAD_LETTER,
                    &body,
                    self.encryption.as_ref(),
                )?;
            }
            for record in producer_sequences {
                let body = producer_sequence_body(&record)?;
                checkpoint_bytes += write_protected_record_to(
                    &mut file,
                    KIND_PRODUCER_SEQUENCE,
                    &body,
                    self.encryption.as_ref(),
                )?;
            }
            for record in groups {
                let body = group_state_body(&record)?;
                checkpoint_bytes += write_protected_record_to(
                    &mut file,
                    KIND_GROUP_STATE,
                    &body,
                    self.encryption.as_ref(),
                )?;
            }
            file.flush()?;
            file.sync_data()?;
        }
        std::fs::rename(&tmp, &path)
            .with_context(|| format!("renaming checkpoint segment {}", path.display()))?;
        fsync_dir(&self.dir)?;
        drop(std::mem::replace(
            &mut self.file,
            OpenOptions::new()
                .create(true)
                .read(true)
                .append(true)
                .open(&path)
                .with_context(|| format!("opening checkpoint segment {}", path.display()))?,
        ));

        let mut deleted = delete_segments(&self.sealed_segments)?;
        if self.active_path.exists() {
            std::fs::remove_file(&self.active_path).with_context(|| {
                format!("removing old WAL segment {}", self.active_path.display())
            })?;
            deleted += 1;
        }
        self.metrics.deleted_segments += deleted;
        self.sealed_segments.clear();
        self.active_segment_id = next_id;
        self.active_path = path;
        self.active_bytes = checkpoint_bytes;
        self.metrics.checkpoints += 1;
        self.metrics.last_checkpoint_duration_ms = millis_since(started);
        self.last_sync = Instant::now();
        fsync_dir(&self.dir)?;
        Ok(())
    }

    pub fn status(&self, retained_message_count: usize, consumer_count: usize) -> WalStatus {
        WalStatus {
            active_segment_id: self.active_segment_id,
            active_segment_path: self.active_path.display().to_string(),
            active_segment_bytes: self.active_bytes,
            sealed_segment_count: self.sealed_segments.len(),
            total_wal_bytes: self.total_wal_bytes(),
            retained_message_count,
            consumer_count,
            next_seq: self.next_seq,
            next_delivery_id: self.next_delivery_id,
            last_replay_duration_ms: self.metrics.last_replay_duration_ms,
            last_checkpoint_duration_ms: self.metrics.last_checkpoint_duration_ms,
            last_fsync_duration_ms: self.metrics.last_fsync_duration_ms,
            rotations: self.metrics.rotations,
            checkpoints: self.metrics.checkpoints,
            truncations: self.metrics.truncations,
            deleted_segments: self.metrics.deleted_segments,
            partition_append_batches: self.metrics.partition_append_batches,
            partition_append_records: self.metrics.partition_append_records,
            partition_append_bytes: self.metrics.partition_append_bytes,
            partition_append_batch_max_records: self.metrics.partition_append_batch_max_records,
            partition_append_batch_max_bytes: self.metrics.partition_append_batch_max_bytes,
            partition_append_batch_wait_us: self.metrics.partition_append_batch_wait_us,
            flushes: self.metrics.flushes,
        }
    }
}
