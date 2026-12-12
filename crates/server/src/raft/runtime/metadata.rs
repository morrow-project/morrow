use super::*;

impl RaftRuntime {
    pub(super) async fn ensure_metadata_bootstrap(&self) -> Result<()> {
        let metadata = self.state_machine.durable_state();
        if !metadata.stream_definitions.is_empty() {
            return self.validate_metadata_configuration(&metadata);
        }
        let replica_order = self.data_node_ids.iter().copied().collect::<Vec<_>>();
        crate::broker_ensure!(
            !replica_order.is_empty(),
            "metadata bootstrap requires at least one data broker"
        );
        let mut assignments = HashMap::new();
        for stream in &self.configured_streams {
            for partition in 0..stream.partitions {
                let replica_count = usize::try_from(stream.storage.replicas)
                    .unwrap_or(replica_order.len())
                    .min(replica_order.len())
                    .max(1);
                let selected = initial_partition_replicas(
                    stream.name.as_str(),
                    partition,
                    &replica_order,
                    replica_count,
                );
                let replicas = selected.iter().copied().collect::<BTreeSet<_>>();
                let leader_id = if self.role == crate::config::ClusterRole::Combined
                    && selected.contains(&self.node_id)
                {
                    self.node_id
                } else {
                    selected[0]
                };
                let active_count = usize::try_from(stream.storage.min_ack_replicas)
                    .unwrap_or(replica_count)
                    .min(replica_count)
                    .max(1);
                let active_commit_set = std::iter::once(leader_id)
                    .chain(
                        replicas
                            .iter()
                            .copied()
                            .filter(move |node| *node != leader_id),
                    )
                    .take(active_count)
                    .collect();
                assignments.insert(
                    partition_key(stream.name.as_str(), partition),
                    PartitionAssignmentMetadata {
                        replicas: replicas.clone(),
                        active_commit_set,
                        replica_set_generation: 1,
                        phase: PartitionReconfigurationPhase::Stable,
                        leader_id,
                        leader_epoch: 1,
                    },
                );
            }
        }
        let response = self
            .client_write(BrokerCommand::MetadataBootstrap {
                streams: self.configured_streams.clone(),
                assignments,
                security_references: self.security_references.clone(),
                feature_gates: [
                    "pull-consumers-v2".to_string(),
                    "controller-directed-replication-v1".to_string(),
                    "partition-local-commit-v1".to_string(),
                ]
                .into_iter()
                .collect(),
            })
            .await?;
        crate::broker_ensure!(
            matches!(
                response,
                BrokerResponse::MetadataBootstrap | BrokerResponse::Noop
            ),
            "metadata bootstrap rejected"
        );
        self.validate_metadata_configuration(&self.state_machine.durable_state())
    }

    pub async fn ensure_metadata_ready(&self) -> Result<()> {
        crate::broker_ensure!(
            self.raft.current_leader().await == Some(self.node_id),
            "not metadata leader"
        );
        self.ensure_metadata_bootstrap().await?;
        Ok(())
    }

    pub(super) fn validate_metadata_configuration(&self, metadata: &DurableState) -> Result<()> {
        crate::broker_ensure!(
            metadata.stream_definitions.len() == self.configured_streams.len()
                && self.configured_streams.iter().all(|stream| {
                    metadata.stream_definitions.get(stream.name.as_str()) == Some(stream)
                }),
            "local stream configuration differs from metadata consensus"
        );
        crate::broker_ensure!(
            metadata.partition_assignments.values().all(|assignment| {
                assignment
                    .replicas
                    .iter()
                    .all(|node| self.nodes.contains_key(node))
            }),
            "partition assignment references an unknown broker"
        );
        Ok(())
    }
}
