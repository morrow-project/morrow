use super::*;

impl RaftRuntime {
    pub(crate) async fn register_with_controller(
        &self,
        controller_id: u64,
        registration: protocol::broker_control::BrokerRegistration,
    ) -> Result<protocol::broker_control::RegistrationAccepted> {
        let response = self
            .data_client(controller_id)
            .await?
            .broker_control(protocol::broker_control::BrokerControlFrame::Register(
                registration,
            ))
            .await?;
        match response {
            protocol::broker_control::BrokerControlFrame::RegisterAccepted(accepted) => {
                Ok(accepted)
            }
            protocol::broker_control::BrokerControlFrame::Error(error) => {
                Err(BrokerError::msg(format!(
                    "broker registration rejected ({}): {}",
                    error.code, error.message
                )))
            }
            _ => Err(BrokerError::msg("unexpected broker registration response")),
        }
    }

    pub(crate) async fn heartbeat_with_controller(
        &self,
        controller_id: u64,
        heartbeat: protocol::broker_control::BrokerHeartbeat,
    ) -> Result<protocol::broker_control::HeartbeatAccepted> {
        match self
            .data_client(controller_id)
            .await?
            .broker_control(protocol::broker_control::BrokerControlFrame::Heartbeat(
                heartbeat,
            ))
            .await?
        {
            protocol::broker_control::BrokerControlFrame::HeartbeatAccepted(accepted) => {
                Ok(accepted)
            }
            protocol::broker_control::BrokerControlFrame::Error(error) => {
                Err(BrokerError::msg(format!(
                    "broker heartbeat rejected ({}): {}",
                    error.code, error.message
                )))
            }
            _ => Err(BrokerError::msg("unexpected heartbeat response")),
        }
    }
}
