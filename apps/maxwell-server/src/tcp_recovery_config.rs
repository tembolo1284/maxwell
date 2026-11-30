//! Optional upstream TCP recovery settings, independent of UDP defaults.
use std::{net::SocketAddr, time::Duration};

use crate::{
    error::{ServerError, ServerResult},
    planck_recovery::PlanckRecoveryClient,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpRecoveryConfig {
    pub address: SocketAddr,
    pub request_timeout: Duration,
    pub max_snapshot_orders: u32,
    pub replay_batch: u32,
    pub max_buffered_events: usize,
}

impl TcpRecoveryConfig {
    #[must_use]
    pub fn new(address: SocketAddr) -> Self {
        Self {
            address,
            request_timeout: Duration::from_secs(5),
            max_snapshot_orders: 1_048_576,
            replay_batch: 512,
            max_buffered_events: 65_536,
        }
    }

    pub fn validate(&self) -> ServerResult<()> {
        if self.address.port() == 0
            || self.address.ip().is_unspecified()
            || self.address.ip().is_multicast()
        {
            return Err(ServerError::InvalidConfig("invalid TCP recovery endpoint"));
        }
        if self.request_timeout.is_zero()
            || self.max_snapshot_orders == 0
            || self.replay_batch == 0
            || self.max_buffered_events == 0
        {
            return Err(ServerError::InvalidConfig("zero TCP recovery limit"));
        }
        Ok(())
    }

    pub fn client(&self) -> ServerResult<PlanckRecoveryClient> {
        self.validate()?;
        PlanckRecoveryClient::new(
            self.address,
            self.request_timeout,
            self.max_snapshot_orders,
            self.replay_batch,
        )
        .map_err(|_| ServerError::InvalidConfig("invalid TCP recovery client configuration"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn valid_defaults() {
        let config = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
        assert!(config.client().is_ok());
    }
    #[test]
    fn rejects_invalid_endpoint() {
        for address in ["0.0.0.0:30002", "127.0.0.1:0", "239.1.1.1:30002"] {
            assert!(
                TcpRecoveryConfig::new(address.parse().unwrap())
                    .validate()
                    .is_err()
            );
        }
    }
    #[test]
    fn rejects_zero_limits() {
        let base = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
        for config in [
            TcpRecoveryConfig {
                request_timeout: Duration::ZERO,
                ..base
            },
            TcpRecoveryConfig {
                max_snapshot_orders: 0,
                ..base
            },
            TcpRecoveryConfig {
                replay_batch: 0,
                ..base
            },
            TcpRecoveryConfig {
                max_buffered_events: 0,
                ..base
            },
        ] {
            assert!(config.validate().is_err());
        }
    }
}
