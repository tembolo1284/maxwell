//! Single-owner TCP recovery state machine. The runtime dispatches jobs and
//! supplies their responses; this module never performs network I/O or publishes.
use maxwell_book::BookManager;
use maxwell_core::{EventEnvelope, FeedId, SequenceNumber};

use crate::{
    error::{ServerError, ServerResult},
    planck_recovery::RecoveryClientError,
    recovery_buffer::RecoveryBuffer,
    recovery_worker::{RecoveryJob, RecoveryResponse},
    replay_reconcile::ReplayCandidate,
    tcp_recovery_config::TcpRecoveryConfig,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryState {
    NeedSnapshot,
    WaitingSnapshot,
    CatchingUp,
    WaitingReplay,
    Ready,
    Failed,
}

/// One attempt, with at most one outstanding worker job. The owner must
/// invalidate publication before starting and keep the original books frozen.
/// On failure, join the outstanding worker before starting another attempt.
pub struct RecoveryCoordinator {
    pub(crate) following: maxwell_planck::planck_wire::Following,
    config: TcpRecoveryConfig,
    feed: FeedId,
    stream_id: u16,
    minimum: u64,
    buffer: RecoveryBuffer,
    candidate: Option<ReplayCandidate>,
    pending: Option<RecoveryJob>,
    state: RecoveryState,
}

impl RecoveryCoordinator {
    // Recheck against the live floor at commit, after any concurrent UDP input.
    pub(crate) fn matches_live_start(
        &self,
        live: &mut maxwell_planck::planck_wire::Following,
    ) -> bool {
        self.state == RecoveryState::Ready
            && live.take(&self.following.venue, self.following.epoch)
                == maxwell_planck::planck_wire::Verdict::Same
    }
    pub fn new(
        config: TcpRecoveryConfig,
        feed: FeedId,
        stream_id: u16,
        minimum: u64,
        observed: u64,
    ) -> ServerResult<Self> {
        config.validate()?;
        if feed.stream_id != maxwell_core::StreamId::new(u32::from(stream_id)) {
            return Err(ServerError::InvalidConfig("recovery stream mismatch"));
        }
        Ok(Self {
            config,
            feed,
            following: Default::default(),
            stream_id,
            minimum,
            buffer: RecoveryBuffer::new(feed, config.max_buffered_events, observed.max(minimum))?,
            candidate: None,
            pending: None,
            state: RecoveryState::NeedSnapshot,
        })
    }

    #[must_use]
    pub const fn state(&self) -> RecoveryState {
        self.state
    }

    #[must_use]
    pub fn observed_watermark(&self) -> u64 {
        self.buffer.observed_watermark()
    }

    /// Explicit terminal failure, including worker spawn failure or panic.
    pub fn fail(&mut self) {
        self.state = RecoveryState::Failed;
        self.candidate = None;
        self.pending = None;
    }

    fn ensure_active(&self) -> ServerResult<()> {
        if self.state == RecoveryState::Failed {
            return Err(ServerError::RecoveryUnavailable);
        }
        Ok(())
    }

    pub fn observe(&mut self, watermark: u64) -> ServerResult<()> {
        self.ensure_active()?;
        let result = self.buffer.observe(watermark).and_then(|()| self.advance());
        if result.is_err() {
            self.fail();
        }
        result
    }

    pub fn push_live(&mut self, event: EventEnvelope) -> ServerResult<()> {
        self.ensure_active()?;
        let next = self
            .candidate
            .as_ref()
            .map_or(self.minimum + 1, |c| c.next_expected().raw());
        let result = self.buffer.push(event, next).and_then(|_| self.advance());
        if result.is_err() {
            self.fail();
        }
        result
    }

    /// Issue at most one job. A replay request is bounded by the observed
    /// watermark and configured batch size. Partial replies are permitted.
    pub fn next_job(&mut self) -> ServerResult<Option<RecoveryJob>> {
        self.ensure_active()?;
        let job = match self.state {
            RecoveryState::NeedSnapshot => {
                self.state = RecoveryState::WaitingSnapshot;
                RecoveryJob::Snapshot {
                    stream_id: self.stream_id,
                }
            }
            RecoveryState::CatchingUp => {
                let next = self
                    .candidate
                    .as_ref()
                    .ok_or(ServerError::InvariantViolation(
                        "missing recovery candidate",
                    ))?
                    .next_expected()
                    .raw();
                let remaining = self.buffer.observed_watermark() - next + 1;
                let count = remaining.min(u64::from(self.config.replay_batch)) as u32;
                self.state = RecoveryState::WaitingReplay;
                RecoveryJob::Replay {
                    stream_id: self.stream_id,
                    first_sequence: next,
                    count,
                }
            }
            _ => return Ok(None),
        };
        self.pending = Some(job);
        Ok(Some(job))
    }

    /// The runtime should retain/log the original worker error before passing
    /// it here. A failed attempt never exposes a partially reconstructed book.
    pub fn accept(
        &mut self,
        current: &BookManager,
        response: Result<RecoveryResponse, RecoveryClientError>,
    ) -> ServerResult<()> {
        self.ensure_active()?;
        let result = self.accept_inner(current, response);
        if result.is_err() {
            self.fail();
        }
        result
    }

    fn accept_inner(
        &mut self,
        current: &BookManager,
        response: Result<RecoveryResponse, RecoveryClientError>,
    ) -> ServerResult<()> {
        let response = response.map_err(|_| ServerError::RecoveryUnavailable)?;

        let start = match &response {
            RecoveryResponse::Snapshot(x) => x.start,
            RecoveryResponse::Replay(x) => x.start,
        };
        use maxwell_planck::planck_wire::Verdict;
        if !matches!(
            self.following.take(&start.venue, start.epoch),
            Verdict::First | Verdict::Same
        ) {
            return Err(ServerError::RecoveryUnavailable);
        }
        match (self.pending.take(), response) {
            (Some(RecoveryJob::Snapshot { .. }), RecoveryResponse::Snapshot(snapshot)) => {
                self.candidate = Some(ReplayCandidate::new(
                    current,
                    &snapshot,
                    self.feed,
                    self.minimum,
                )?);
                self.buffer.observe(snapshot.last_sequence)?;
            }
            (
                Some(RecoveryJob::Replay {
                    first_sequence,
                    count,
                    ..
                }),
                RecoveryResponse::Replay(replay),
            ) => {
                if replay.first_sequence != first_sequence || replay.messages.len() > count as usize
                {
                    return Err(ServerError::InvalidState("unexpected replay response"));
                }
                self.buffer.verify_overlap(&replay)?;
                self.candidate
                    .as_mut()
                    .ok_or(ServerError::InvariantViolation(
                        "missing recovery candidate",
                    ))?
                    .apply_replay(&replay)?;
            }
            _ => return Err(ServerError::InvalidState("unexpected recovery response")),
        }
        self.state = RecoveryState::CatchingUp;
        self.advance()
    }

    fn advance(&mut self) -> ServerResult<()> {
        // Freeze the candidate cursor while a replay is outstanding. Otherwise
        // live events could advance it past the requested replay start.
        if self.pending.is_some() {
            return Ok(());
        }
        let Some(candidate) = self.candidate.as_mut() else {
            return Ok(());
        };
        while let Some(event) = self.buffer.pop_next(candidate.next_expected().raw())? {
            candidate.apply_buffered(event)?;
        }
        self.state = if candidate.next_expected().raw() > self.buffer.observed_watermark() {
            RecoveryState::Ready
        } else {
            RecoveryState::CatchingUp
        };
        Ok(())
    }

    /// Consume a synchronized candidate. The caller still owns atomic global
    /// sequencer installation and downstream resynchronization. Call on the
    /// same owner thread without processing intervening live events.
    pub fn finish(mut self) -> ServerResult<(BookManager, SequenceNumber)> {
        if self.state != RecoveryState::Ready || self.pending.is_some() || !self.buffer.is_empty() {
            return Err(ServerError::InvalidState("recovery is not ready"));
        }
        self.candidate
            .take()
            .ok_or(ServerError::InvariantViolation(
                "missing recovery candidate",
            ))?
            .finish(self.buffer.observed_watermark())
    }
}
