use super::*;
use std::collections::HashSet;

#[tokio::test]
async fn pipelined_acks_all_arrive_before_a_later_barrier_reply() {
    let scenario = Scenario::new();
    let mut publisher = scenario.connect_durable("publisher1", 25).await;

    for index in 0..40 {
        publisher
            .publish_qos(
                "orders/created",
                b"hello",
                protocol::AckLevel::Accepted,
                &format!("msg-{index}"),
            )
            .await;
    }
    publisher.write_line("PING").await;

    let mut acked = HashSet::new();
    for _ in 0..40 {
        let frame = publisher.read_frame().await;
        let rest = frame
            .strip_prefix("P-ACK msg-")
            .unwrap_or_else(|| panic!("expected a producer ack, got {frame:?}"));
        acked.insert(rest.split(' ').next().unwrap().to_string());
    }
    assert_eq!(
        acked.len(),
        40,
        "every pipelined publish is acknowledged once"
    );
    publisher.expect_pong().await;
}
