use super::*;

#[test]
fn metadata_bootstrap_and_partition_commit_contain_no_message_data() {
    let mut state = DurableState::new(nodes());
    assert_eq!(
        state.apply_command(BrokerCommand::MetadataBootstrap {
            streams: vec![stream()],
            assignments: assignment(),
            security_references: ["cluster-auth-token".into()].into_iter().collect(),
            feature_gates: ["controller-directed-replication-v1".into()]
                .into_iter()
                .collect(),
        }),
        BrokerResponse::MetadataBootstrap
    );
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 0,
            checksum: 7,
            leader_id: 1,
            leader_epoch: 1,
        }),
        BrokerResponse::PartitionCommit {
            high_watermark: 0,
            leader_epoch: 1,
        }
    );
    assert!(state.messages.is_empty());
    let encoded = serde_json::to_vec(&state).unwrap();
    assert!(
        !encoded
            .windows(b"payload-marker".len())
            .any(|bytes| bytes == b"payload-marker")
    );
    assert!(encoded.len() < 4_096);
}

#[test]
fn partition_commit_is_idempotent_but_rejects_gaps_and_stale_epochs() {
    let mut state = DurableState::new(nodes());
    state.apply_command(BrokerCommand::MetadataBootstrap {
        streams: vec![stream()],
        assignments: assignment(),
        security_references: BTreeSet::new(),
        feature_gates: BTreeSet::new(),
    });
    let first = BrokerCommand::PartitionCommit {
        stream: "orders".into(),
        partition: 0,
        offset: 0,
        checksum: 7,
        leader_id: 1,
        leader_epoch: 1,
    };
    assert!(matches!(
        state.apply_command(first.clone()),
        BrokerResponse::PartitionCommit { .. }
    ));
    assert!(matches!(
        state.apply_command(first),
        BrokerResponse::PartitionCommit { .. }
    ));
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 1,
            checksum: 8,
            leader_id: 2,
            leader_epoch: 0,
        }),
        BrokerResponse::Noop
    );
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 2,
            checksum: 9,
            leader_id: 2,
            leader_epoch: 2,
        }),
        BrokerResponse::Noop
    );
}

#[test]
fn partition_leader_epoch_must_be_committed_before_the_new_leader_can_commit_data() {
    let mut state = DurableState::new(nodes());
    let mut assignments = assignment();
    assignments
        .get_mut(&partition_key("orders", 0))
        .unwrap()
        .replicas
        .insert(2);
    assignments
        .get_mut(&partition_key("orders", 0))
        .unwrap()
        .active_commit_set
        .insert(2);
    state.apply_command(BrokerCommand::MetadataBootstrap {
        streams: vec![stream()],
        assignments,
        security_references: BTreeSet::new(),
        feature_gates: BTreeSet::new(),
    });
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 0,
            checksum: 7,
            leader_id: 2,
            leader_epoch: 2,
        }),
        BrokerResponse::Noop
    );
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionLeaderUpdate {
            stream: "orders".into(),
            partition: 0,
            leader_id: 2,
            leader_epoch: 2,
        }),
        BrokerResponse::PartitionLeaderUpdate {
            leader_id: 2,
            leader_epoch: 2,
        }
    );
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 0,
            checksum: 7,
            leader_id: 2,
            leader_epoch: 2,
        }),
        BrokerResponse::PartitionCommit {
            high_watermark: 0,
            leader_epoch: 2,
        }
    );
}

#[test]
fn fenced_reconfiguration_requires_catch_up_before_activation_and_fences_old_generation() {
    let mut state = DurableState::new(nodes());
    let mut assignments = assignment();
    let metadata = assignments.get_mut(&partition_key("orders", 0)).unwrap();
    metadata.replicas.insert(2);
    state.apply_command(BrokerCommand::MetadataBootstrap {
        streams: vec![stream()],
        assignments,
        security_references: BTreeSet::new(),
        feature_gates: BTreeSet::new(),
    });
    assert!(matches!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 0,
            checksum: 7,
            leader_id: 1,
            leader_epoch: 1,
        }),
        BrokerResponse::PartitionCommit { .. }
    ));
    assert!(matches!(
        state.apply_command(BrokerCommand::PartitionReconfiguration {
            stream: "orders".into(),
            partition: 0,
            generation: 1,
            phase: PartitionReconfigurationPhase::CatchingUp {
                candidate: 2,
                committed_offset: 0,
                digest: 7
            },
            replicas: [1, 2].into_iter().collect(),
            active_commit_set: [1].into_iter().collect(),
            leader_id: 1,
            leader_epoch: 1,
            committed_offset: None,
            committed_checksum: None,
        }),
        BrokerResponse::PartitionReconfiguration { .. }
    ));
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionReconfiguration {
            stream: "orders".into(),
            partition: 0,
            generation: 2,
            phase: PartitionReconfigurationPhase::Activating { candidate: 2 },
            replicas: [1, 2].into_iter().collect(),
            active_commit_set: [1, 2].into_iter().collect(),
            leader_id: 1,
            leader_epoch: 2,
            committed_offset: Some(0),
            committed_checksum: Some(7),
        }),
        BrokerResponse::PartitionReconfiguration {
            generation: 2,
            phase: PartitionReconfigurationPhase::Activating { candidate: 2 },
        }
    );
    assert_eq!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 1,
            checksum: 8,
            leader_id: 1,
            leader_epoch: 2,
        }),
        BrokerResponse::Noop
    );
    assert!(matches!(
        state.apply_command(BrokerCommand::PartitionReconfiguration {
            stream: "orders".into(),
            partition: 0,
            generation: 2,
            phase: PartitionReconfigurationPhase::Stable,
            replicas: [1, 2].into_iter().collect(),
            active_commit_set: [1, 2].into_iter().collect(),
            leader_id: 2,
            leader_epoch: 3,
            committed_offset: None,
            committed_checksum: None,
        }),
        BrokerResponse::PartitionReconfiguration { .. }
    ));
    assert!(matches!(
        state.apply_command(BrokerCommand::PartitionCommit {
            stream: "orders".into(),
            partition: 0,
            offset: 1,
            checksum: 8,
            leader_id: 2,
            leader_epoch: 3,
        }),
        BrokerResponse::PartitionCommit { .. }
    ));
}

#[test]
fn consumer_metadata_upsert_and_delete_are_consensus_managed() {
    let mut state = DurableState::new(nodes());
    let record = ConsumerRecord {
        consumer_id: "durable-client-sid".into(),
        filter_subject: "orders/*".into(),
        queue_group: None,
        ack_timeout_ms: 30_000,
        max_in_flight: 1024,
        start_position: protocol::StartPosition::Latest,
        retry_policy: protocol::RetryPolicy::default(),
    };
    assert_eq!(
        state.apply_command(BrokerCommand::ConsumerUpsert {
            record: record.clone(),
        }),
        BrokerResponse::ConsumerUpsert
    );
    assert_eq!(state.consumers["durable-client-sid"].record, record);
    assert_eq!(
        state.apply_command(BrokerCommand::ConsumerDelete {
            consumer_id: "durable-client-sid".into(),
        }),
        BrokerResponse::ConsumerDelete
    );
    assert!(state.consumers.is_empty());
}

#[test]
fn consumer_group_metadata_and_offsets_are_consensus_managed() {
    let mut coordinator =
        crate::consumer_group::GroupCoordinator::new(3, Default::default()).unwrap();
    coordinator.join("member-a", None, 0).unwrap();
    let record = coordinator.record();
    let mut state = DurableState::new(nodes());
    assert_eq!(
        state.apply_command(BrokerCommand::GroupUpsert {
            group: "orders".into(),
            record: record.clone(),
        }),
        BrokerResponse::GroupUpsert
    );
    assert_eq!(state.groups["orders"], record);
    assert_eq!(
        state.groups["orders"].snapshot.committed_offsets,
        record.snapshot.committed_offsets
    );
}

#[test]
fn policy_replacements_are_monotonic_and_consensus_managed() {
    let mut state = DurableState::new(nodes());
    let snapshot = crate::tenancy::PolicySnapshot {
        generation: 4,
        roles: [(
            "publisher".to_string(),
            crate::tenancy::Role {
                name: "publisher".to_string(),
                permissions: [crate::tenancy::Permission::Publish].into_iter().collect(),
            },
        )]
        .into_iter()
        .collect(),
        bindings: Vec::new(),
    };
    assert_eq!(
        state.apply_command(BrokerCommand::PolicyReplace {
            snapshot: snapshot.clone(),
        }),
        BrokerResponse::PolicyReplace { generation: 4 }
    );
    assert_eq!(state.policy, Some(snapshot.clone()));
    assert_eq!(
        state.apply_command(BrokerCommand::PolicyReplace {
            snapshot: crate::tenancy::PolicySnapshot {
                generation: 3,
                ..snapshot
            },
        }),
        BrokerResponse::Noop
    );
}

#[test]
fn initial_partition_leaders_round_robin_across_data_brokers() {
    let eligible = [3, 7, 11];
    let leaders = (0..7)
        .map(|partition| crate::raft::runtime::initial_partition_leader(&eligible, partition))
        .collect::<Vec<_>>();
    assert_eq!(leaders, vec![3, 7, 11, 3, 7, 11, 3]);
}

#[test]
fn initial_partition_replicas_are_stable_and_bounded_when_brokers_grow() {
    let original = [3, 7, 11];
    let expanded = [3, 7, 11, 19];
    let first = crate::raft::runtime::initial_partition_replicas("orders", 4, &original, 2);
    assert_eq!(
        first,
        crate::raft::runtime::initial_partition_replicas("orders", 4, &original, 2)
    );
    assert_eq!(first.len(), 2);
    assert!(first.iter().all(|node| original.contains(node)));

    let after_add = crate::raft::runtime::initial_partition_replicas("orders", 4, &expanded, 2);
    assert_eq!(after_add.len(), 2);
    assert!(after_add.iter().all(|node| expanded.contains(node)));
}

#[test]
fn stream_partition_update_advances_epoch_and_adds_only_new_assignments() {
    let mut state = DurableState::new(nodes());
    let assignments = assignment();
    state.apply_command(BrokerCommand::MetadataBootstrap {
        streams: vec![stream()],
        assignments,
        security_references: BTreeSet::new(),
        feature_gates: BTreeSet::new(),
    });
    let mut expanded = stream();
    expanded.partitions = 2;
    expanded.partitioning.epoch = 2;
    let mut new_assignment = PartitionAssignmentMetadata {
        replicas: [1].into_iter().collect(),
        active_commit_set: [1].into_iter().collect(),
        replica_set_generation: 1,
        phase: PartitionReconfigurationPhase::Stable,
        leader_id: 1,
        leader_epoch: 1,
    };
    new_assignment.normalize();
    assert_eq!(
        state.apply_command(BrokerCommand::StreamPartitionsUpdate {
            stream: expanded,
            assignments: [(partition_key("orders", 1), new_assignment)]
                .into_iter()
                .collect(),
        }),
        BrokerResponse::StreamPartitionsUpdate
    );
    assert_eq!(state.stream_definitions["orders"].partitions, 2);
    assert_eq!(state.stream_definitions["orders"].partitioning.epoch, 2);
    assert!(
        state
            .partition_assignments
            .contains_key(&partition_key("orders", 1))
    );
}
