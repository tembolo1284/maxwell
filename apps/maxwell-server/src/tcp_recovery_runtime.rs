//! Owner-thread driver for a single TCP recovery attempt.
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use maxwell_book::BookManager;
use maxwell_core::EventEnvelope;

use crate::error::{ServerError, ServerResult};
use crate::planck_recovery::{PlanckRecoveryClient, RecoveryClientError};
use crate::recovery_coordinator::{RecoveryCoordinator, RecoveryState};
use crate::recovery_worker::{RecoveryResponse, spawn_recovery};
use crate::tcp_recovery_config::TcpRecoveryConfig;

type Worker = JoinHandle<Result<RecoveryResponse, RecoveryClientError>>;

/// Owns the coordinator and at most one network worker. The caller freezes
/// the server before construction and commits or aborts on the same thread.
pub struct TcpRecoveryRuntime {
    coordinator: RecoveryCoordinator,
    client: PlanckRecoveryClient,
    worker: Option<Worker>,
    retired: bool,
    started: Instant,
    timeout: Duration,
}

impl TcpRecoveryRuntime {
    /// Construct a driver with a total attempt budget, separate from the
    /// per-request timeout. No network operation is started here.
    ///
    /// # Errors
    /// Returns an error for invalid configuration or a zero attempt budget.
    pub fn new(
        coordinator: RecoveryCoordinator,
        config: TcpRecoveryConfig,
        timeout: Duration,
    ) -> ServerResult<Self> {
        if timeout.is_zero() {
            return Err(ServerError::InvalidConfig(
                "zero TCP recovery attempt timeout",
            ));
        }
        Ok(Self {
            coordinator,
            client: config.client()?,
            worker: None,
            retired: false,
            started: Instant::now(),
            timeout,
        })
    }

    #[must_use]
    pub const fn state(&self) -> RecoveryState {
        self.coordinator.state()
    }

    #[must_use]
    pub fn observed_watermark(&self) -> u64 {
        self.coordinator.observed_watermark()
    }

    fn check_deadline(&mut self) -> ServerResult<()> {
        if self.started.elapsed() >= self.timeout {
            self.coordinator.fail();
        }
        if self.state() == RecoveryState::Failed {
            return Err(ServerError::RecoveryUnavailable);
        }
        Ok(())
    }

    /// Record a live feed watermark without mutating the active books.
    ///
    /// # Errors
    /// Returns an error if the attempt expired or the watermark is invalid.
    pub fn observe(&mut self, watermark: u64) -> ServerResult<()> {
        self.check_deadline()?;
        self.coordinator.observe(watermark)
    }

    /// Buffer one translated live event.
    ///
    /// # Errors
    /// Returns an error on expiry, invalid events or buffer exhaustion.
    pub fn push_live(&mut self, event: EventEnvelope) -> ServerResult<()> {
        self.check_deadline()?;
        self.coordinator.push_live(event)
    }

    // Keep the one outstanding handle until it can be joined without blocking.
    // Its response belongs to a retired generation, even if it arrives late.
    pub(crate) fn replace_session(&mut self, coordinator: RecoveryCoordinator) {
        self.retired = self.worker.is_some();
        self.coordinator = coordinator;
        self.started = Instant::now();
    }

    /// Collect a finished worker and dispatch at most one new job. Never
    /// waits for network I/O; snapshot staging itself runs on this thread.
    ///
    /// # Errors
    /// Returns an error on expiry, worker failure or invalid recovery data.
    pub fn poll(&mut self, current: &BookManager) -> ServerResult<RecoveryState> {
        self.poll_inner(current, None)?
            .ok_or(ServerError::RecoveryUnavailable)
    }

    // None signals a newer start first seen on TCP. The caller must
    // invalidate the old session and request a fresh snapshot.
    pub(crate) fn poll_inner(
        &mut self,
        current: &BookManager,
        live: Option<(&mut crate::floor::Floor, maxwell_core::FeedId)>,
    ) -> ServerResult<Option<RecoveryState>> {
        self.check_deadline()?;
        if self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            let worker = self
                .worker
                .take()
                .ok_or(ServerError::InvariantViolation("missing recovery worker"))?;
            let response = match worker.join() {
                Ok(response) => response,
                Err(_) => {
                    self.coordinator.fail();
                    return Err(ServerError::RecoveryUnavailable);
                }
            };

            if !std::mem::take(&mut self.retired) {
                if let (Some((floor, feed)), Ok(reply)) = (live, &response) {
                    use maxwell_planck::planck_wire::Verdict;
                    let id = match reply {
                        RecoveryResponse::Snapshot(s) => s.start,
                        RecoveryResponse::Replay(r) => r.start,
                    };
                    match floor.observe(id, feed)? {
                        Verdict::Newer => return Ok(None),
                        Verdict::Same | Verdict::First => {}
                        _ => {
                            self.coordinator.fail();
                            return Err(ServerError::RecoveryUnavailable);
                        }
                    }
                }
                self.coordinator.accept(current, response)?;
            }
        }
        self.check_deadline()?;
        if self.worker.is_none()
            && let Some(job) = self.coordinator.next_job()?
        {
            match spawn_recovery(self.client, job) {
                Ok(worker) => self.worker = Some(worker),
                Err(error) => {
                    self.coordinator.fail();
                    return Err(ServerError::Io(error));
                }
            }
        }
        Ok(Some(self.state()))
    }

    /// Return the ready coordinator for atomic server commit. No live events
    /// may intervene between this operation and commit.
    ///
    /// # Errors
    /// Returns an error if the attempt expired or is not ready.
    pub fn into_ready(mut self) -> ServerResult<RecoveryCoordinator> {
        if let Err(error) = self.check_deadline() {
            self.abort();
            return Err(error);
        }
        if self.worker.is_some() || self.state() != RecoveryState::Ready {
            self.abort();
            return Err(ServerError::InvalidState("TCP recovery not ready"));
        }
        Ok(self.coordinator)
    }

    /// Fail the attempt and join its worker. This may block until the current
    /// request's deadline; call on the terminal cleanup path, not in poll.
    pub fn abort(mut self) {
        self.coordinator.fail();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
