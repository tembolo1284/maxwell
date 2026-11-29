//! One bounded TCP recovery operation off the book-owning thread.
//! The runtime owns the handle and must join it before starting another job.
use crate::planck_recovery::{
    PlanckRecoveryClient, PlanckReplay, PlanckSnapshot, RecoveryClientError,
};
use std::io;
use std::thread::{self, JoinHandle};

#[derive(Debug, Clone, Copy)]
pub enum RecoveryJob {
    Snapshot {
        stream_id: u16,
    },
    Replay {
        stream_id: u16,
        first_sequence: u64,
        count: u32,
    },
}

#[derive(Debug)]
pub enum RecoveryResponse {
    Snapshot(PlanckSnapshot),
    Replay(PlanckReplay),
}

/// No shared mutable market state and no unbounded request queue.
/// Client deadlines bound network operations; the owner polls is_finished.
/// Dropping the returned handle detaches the thread, so retain and join it.
pub fn spawn_recovery(
    client: PlanckRecoveryClient,
    job: RecoveryJob,
) -> io::Result<JoinHandle<Result<RecoveryResponse, RecoveryClientError>>> {
    thread::Builder::new()
        .name("planck-recovery".into())
        .spawn(move || match job {
            RecoveryJob::Snapshot { stream_id } => {
                client.snapshot(stream_id).map(RecoveryResponse::Snapshot)
            }
            RecoveryJob::Replay {
                stream_id,
                first_sequence,
                count,
            } => client
                .replay(stream_id, first_sequence, count)
                .map(RecoveryResponse::Replay),
        })
}
