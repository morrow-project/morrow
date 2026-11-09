use super::*;
use tokio::task::JoinSet;

/// Most acknowledged publishes one connection may have in flight before its
/// reader waits for one of them to finish.
pub(super) const MAX_PIPELINED_PUBLISHES: usize = 8;

/// Only acknowledged publishes are pipelined. Their `P-ACK` carries the message
/// id, so replies can finish in any order. Every other command is a barrier.
pub(super) fn is_pipelineable(command: &Command) -> bool {
    matches!(command, Command::Pub { ack: Some(_), .. })
}

impl Morrow {
    /// Publish with the serial admission rule: an exhausted foreground budget
    /// rejects the publish.
    pub(super) async fn publish(
        &self,
        publisher_id: u64,
        subject_name: String,
        reply_to: Option<String>,
        headers: Vec<(String, String)>,
        key: Option<Vec<u8>>,
        payload: Vec<u8>,
        producer_ack: Option<protocol::ProducerAckRequest>,
    ) -> Result<()> {
        self.publish_admitted(
            publisher_id,
            subject_name,
            reply_to,
            headers,
            key,
            payload,
            producer_ack,
            false,
        )
        .await
    }

    /// Start a pipelined command. Errors are reported exactly as on the serial path.
    pub(super) fn spawn_pipelined(
        &self,
        pipeline: &mut JoinSet<()>,
        connection_id: u64,
        command: Command,
    ) {
        let broker = self.clone();
        pipeline.spawn(async move {
            let result = match command {
                Command::Pub {
                    subject,
                    reply_to,
                    headers,
                    key,
                    payload,
                    ack,
                } => {
                    broker
                        .publish_admitted(
                            connection_id,
                            subject,
                            reply_to,
                            headers,
                            key,
                            payload,
                            ack,
                            true,
                        )
                        .await
                }
                other => broker.handle_command(connection_id, other).await,
            };
            if let Err(err) = result {
                let _ = broker
                    .send_to(connection_id, protocol::err(&err.to_string()))
                    .await;
            }
        });
    }
}
