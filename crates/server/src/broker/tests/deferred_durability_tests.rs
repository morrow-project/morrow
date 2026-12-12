use super::*;

async fn register_connection(scenario: &Scenario) -> (TestClient, u64) {
    let client = scenario.connect().await;
    let id = {
        let connections = scenario.broker().connections.lock().await;
        *connections
            .clients
            .keys()
            .max()
            .expect("connection registered")
    };
    (client, id)
}

async fn wal_flushes(scenario: &Scenario) -> u64 {
    scenario.broker().wal.status(0, 0).flushes
}

#[tokio::test]
async fn unacked_stream_publish_defers_fsync_until_read_burst_ends() {
    let scenario = Scenario::new();
    let (_client, id) = register_connection(&scenario).await;
    let before = wal_flushes(&scenario).await;

    scenario
        .broker()
        .publish(
            id,
            "orders/created".to_string(),
            None,
            Vec::new(),
            None,
            b"hello".to_vec(),
            None,
        )
        .await
        .unwrap();

    {
        let connections = scenario.broker().connections.lock().await;
        assert!(connections.clients[&id].deferred_durability);
    }

    scenario
        .broker()
        .flush_deferred_publishes(id)
        .await
        .unwrap();

    assert!(
        wal_flushes(&scenario).await > before,
        "burst end must fsync"
    );
    let connections = scenario.broker().connections.lock().await;
    assert!(!connections.clients[&id].deferred_durability);
}

#[tokio::test]
async fn flush_without_deferred_publish_is_a_noop() {
    let scenario = Scenario::new();
    let (_client, id) = register_connection(&scenario).await;
    let before = wal_flushes(&scenario).await;

    scenario
        .broker()
        .flush_deferred_publishes(id)
        .await
        .unwrap();
    scenario
        .broker()
        .flush_deferred_publishes_when_idle(id, false)
        .await
        .unwrap();

    assert_eq!(wal_flushes(&scenario).await, before);
}

#[tokio::test]
async fn unacked_publish_without_connection_flushes_immediately() {
    let scenario = Scenario::new();
    let before = wal_flushes(&scenario).await;

    scenario
        .broker()
        .publish(
            u64::MAX,
            "orders/created".to_string(),
            None,
            Vec::new(),
            None,
            b"hello".to_vec(),
            None,
        )
        .await
        .unwrap();

    assert!(wal_flushes(&scenario).await > before);
}

#[tokio::test]
async fn acknowledged_high_durability_publish_still_flushes_inline() {
    let scenario = Scenario::new();
    let (_client, id) = register_connection(&scenario).await;
    let before = wal_flushes(&scenario).await;

    scenario
        .broker()
        .publish(
            id,
            "orders/created".to_string(),
            None,
            Vec::new(),
            None,
            b"hello".to_vec(),
            Some(protocol::ProducerAckRequest {
                level: protocol::AckLevel::HighDurability,
                msg_id: "msg-1".to_string(),
                producer: None,
            }),
        )
        .await
        .unwrap();

    assert!(wal_flushes(&scenario).await > before);
    let connections = scenario.broker().connections.lock().await;
    assert!(!connections.clients[&id].deferred_durability);
}
