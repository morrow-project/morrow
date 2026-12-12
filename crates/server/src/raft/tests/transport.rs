use super::*;

#[tokio::test]
async fn raft_request_rejects_invalid_auth_token() {
    let request = AuthenticatedRaftRequest {
        node_id: 1,
        auth_token: "wrong-token".into(),
        request: RaftRequest::FullSnapshot {
            vote: BrokerVote::new_committed(1, 1),
            meta: BrokerSnapshotMeta {
                last_log_id: None,
                last_membership: StoredMembership::new(
                    None,
                    Membership::new(vec![], nodes()).unwrap(),
                ),
            },
            data: Vec::new(),
        },
    };
    let mut frame = Vec::new();
    write_frame(&mut frame, &request).await.unwrap();
    let mut reader = &frame[..];

    let err = read_authenticated_request(&mut reader, "right-token", None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid Raft auth token"));
}

#[tokio::test]
async fn raft_request_rejects_node_id_that_differs_from_certificate() {
    let request = AuthenticatedRaftRequest {
        node_id: 1,
        auth_token: "right-token".into(),
        request: RaftRequest::FullSnapshot {
            vote: BrokerVote::new_committed(1, 1),
            meta: BrokerSnapshotMeta {
                last_log_id: None,
                last_membership: StoredMembership::new(
                    None,
                    Membership::new(vec![], nodes()).unwrap(),
                ),
            },
            data: Vec::new(),
        },
    };
    let mut frame = Vec::new();
    write_frame(&mut frame, &request).await.unwrap();
    let mut reader = &frame[..];

    let err = read_authenticated_request(&mut reader, "right-token", Some(2))
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("Raft request node ID does not match peer certificate")
    );
}

#[tokio::test]
async fn binary_partition_frames_preserve_byte_strings_and_reject_unknown_versions() {
    let request = RaftRequest::DataAppend(DataAppendRequest {
        leader_id: 1,
        leader_epoch: 2,
        replica_set_generation: 1,
        fsync: true,
        committed_high_watermark: Some(4),
        predecessor_offset: Some(4),
        predecessor_checksum: Some(7),
        batch_digest: 0,
        durability: DurabilityBoundary::LocalFlush,
        envelope: MessageEnvelope {
            namespace: "default".into(),
            stream: StreamId::new("orders").unwrap(),
            partition: PartitionId(0),
            offset: 5,
            subject: "orders.created".into(),
            key: Some(vec![0, 1, 255]),
            headers: Vec::new(),
            timestamp_ms: 1,
            reply_to: None,
            schema_id: None,
            payload: vec![0, 127, 255],
            partitioning_epoch: 1,
            leader_epoch: 2,
            legacy_seq: 0,
        },
    });
    let mut frame = Vec::new();
    write_frame(&mut frame, &request).await.unwrap();
    assert_eq!(frame[4], RAFT_PROTOCOL_VERSION);
    assert!(!frame.windows(3).any(|window| window == [0, b',', 1]));
    let mut reader = &frame[..];
    let decoded: RaftRequest = read_frame(&mut reader).await.unwrap();
    assert!(matches!(decoded, RaftRequest::DataAppend(_)));

    let batch = RaftRequest::DataAppendBatch(vec![match request {
        RaftRequest::DataAppend(request) => request,
        _ => unreachable!(),
    }]);
    let mut batch_frame = Vec::new();
    write_frame(&mut batch_frame, &batch).await.unwrap();
    let mut batch_reader = &batch_frame[..];
    assert!(matches!(
        read_frame::<_, RaftRequest>(&mut batch_reader).await.unwrap(),
        RaftRequest::DataAppendBatch(requests) if requests.len() == 1
    ));

    frame[4] = RAFT_PROTOCOL_VERSION.saturating_add(1);
    let mut reader = &frame[..];
    let error = read_frame::<_, RaftRequest>(&mut reader).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("unsupported Raft protocol version")
    );
}

#[test]
fn partition_batch_size_accounts_for_envelope_metadata() {
    let envelope = MessageEnvelope {
        namespace: "tenant-with-a-long-name".into(),
        stream: StreamId::new("orders").unwrap(),
        partition: PartitionId(0),
        offset: 0,
        subject: "orders.created.with.additional.routing.metadata".into(),
        key: Some(vec![1; 64]),
        headers: vec![crate::partition_log::MessageHeader {
            name: "trace-id".into(),
            value: "trace-value".into(),
        }],
        timestamp_ms: 0,
        reply_to: Some("reply.orders".into()),
        schema_id: None,
        payload: vec![2; 8],
        partitioning_epoch: 1,
        leader_epoch: 1,
        legacy_seq: 0,
    };
    assert!(data_append_envelope_bytes(&envelope) > envelope.payload.len());
}

#[test]
fn partition_append_batches_are_single_partition_and_contiguous() {
    let request = DataAppendRequest {
        leader_id: 1,
        leader_epoch: 1,
        replica_set_generation: 1,
        fsync: false,
        committed_high_watermark: None,
        predecessor_offset: Some(4),
        predecessor_checksum: None,
        batch_digest: 0,
        durability: DurabilityBoundary::Memory,
        envelope: MessageEnvelope {
            namespace: "default".into(),
            stream: StreamId::new("orders").unwrap(),
            partition: PartitionId(0),
            offset: 5,
            subject: "orders.created".into(),
            key: None,
            headers: Vec::new(),
            timestamp_ms: 0,
            reply_to: None,
            schema_id: None,
            payload: vec![1],
            partitioning_epoch: 1,
            leader_epoch: 1,
            legacy_seq: 1,
        },
    };
    let mut next = request.clone();
    next.envelope.offset = 6;
    next.predecessor_offset = Some(5);
    assert!(valid_data_append_batch(&[request.clone(), next]));

    let mut mixed = request.clone();
    mixed.envelope.partition = PartitionId(1);
    assert!(!valid_data_append_batch(&[request, mixed]));
}
