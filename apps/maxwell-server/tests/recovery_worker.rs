//! Recovery worker dispatch and lifecycle regression tests.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use maxwell_planck::planck_wire::{
    MdDeleted, MdMessage, RecoveryRejectReason, RecoveryRejected, ReplayBegin, ReplayRequest,
    SnapshotBegin, SnapshotEnd, SnapshotRequest,
};
use maxwell_server::planck_recovery::{PlanckRecoveryClient, RecoveryClientError};
use maxwell_server::recovery_worker::{RecoveryJob, RecoveryResponse, spawn_recovery};

const STREAM: u16 = 2;
const TIMEOUT: Duration = Duration::from_secs(3);

fn client(address: SocketAddr) -> PlanckRecoveryClient {
    PlanckRecoveryClient::new(address, TIMEOUT, 8, 8).unwrap()
}

fn exchange(
    request: &[u8],
    response: &[u8],
    job: RecoveryJob,
) -> Result<RecoveryResponse, RecoveryClientError> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            socket.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut received = vec![0; request.len()];
            socket.read_exact(&mut received).unwrap();
            assert_eq!(received, request);
            socket.write_all(response).unwrap();
        });
        let result = spawn_recovery(client(address), job)
            .unwrap()
            .join()
            .unwrap();
        server.join().unwrap();
        result
    })
}

fn empty_snapshot() -> Vec<u8> {
    let mut bytes = SnapshotBegin {
        stream_id: STREAM,
        venue: maxwell_planck::planck_wire::VenueId {
            history_high: 1,
            history_low: 2,
            generation: 3,
        },
        epoch: 4,
        last_sequence: 42,
        orders: 0,
    }
    .to_bytes()
    .to_vec();
    bytes.extend_from_slice(
        &SnapshotEnd {
            stream_id: STREAM,
            last_sequence: 42,
        }
        .to_bytes(),
    );
    bytes
}

#[test]
fn dispatches_snapshot() {
    let result = exchange(
        &SnapshotRequest::new(STREAM).to_bytes(),
        &empty_snapshot(),
        RecoveryJob::Snapshot { stream_id: STREAM },
    )
    .unwrap();
    let RecoveryResponse::Snapshot(snapshot) = result else {
        panic!("expected snapshot")
    };
    assert_eq!(snapshot.stream_id, STREAM);
    assert_eq!(snapshot.last_sequence, 42);
    assert!(snapshot.orders.is_empty());
}

#[test]
fn dispatches_partial_replay() {
    let event = MdDeleted {
        symbol_id: 1,
        order_id: 9,
        timestamp: 3,
    };
    let mut bytes = ReplayBegin {
        stream_id: STREAM,
        venue: maxwell_planck::planck_wire::VenueId {
            history_high: 1,
            history_low: 2,
            generation: 3,
        },
        epoch: 4,
        first_sequence: 43,
        count: 1,
    }
    .to_bytes()
    .to_vec();
    bytes.extend_from_slice(&event.to_bytes());
    let result = exchange(
        &ReplayRequest::new(STREAM, 43, 8).to_bytes(),
        &bytes,
        RecoveryJob::Replay {
            stream_id: STREAM,
            first_sequence: 43,
            count: 8,
        },
    )
    .unwrap();
    let RecoveryResponse::Replay(replay) = result else {
        panic!("expected replay")
    };
    assert_eq!(replay.stream_id, STREAM);
    assert_eq!(replay.first_sequence, 43);
    assert_eq!(replay.messages, [MdMessage::Deleted(event)]);
}

#[test]
fn preserves_venue_rejection() {
    let result = exchange(
        &SnapshotRequest::new(STREAM).to_bytes(),
        &RecoveryRejected {
            reason: RecoveryRejectReason::Busy,
        }
        .to_bytes(),
        RecoveryJob::Snapshot { stream_id: STREAM },
    );
    assert!(matches!(
        result,
        Err(RecoveryClientError::Rejected(RecoveryRejectReason::Busy))
    ));
}

#[test]
fn invalid_job_returns_error_without_connecting() {
    let address = "127.0.0.1:0".parse().unwrap();
    let result = spawn_recovery(
        client(address),
        RecoveryJob::Replay {
            stream_id: STREAM,
            first_sequence: 0,
            count: 1,
        },
    )
    .unwrap()
    .join()
    .unwrap();
    assert!(matches!(result, Err(RecoveryClientError::Invalid(_))));
}

#[test]
fn owner_can_continue_while_worker_waits() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (ready_tx, ready_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    thread::scope(|scope| {
        let server = scope.spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            socket.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut request = [0; 8];
            socket.read_exact(&mut request).unwrap();
            assert_eq!(request, SnapshotRequest::new(STREAM).to_bytes());
            ready_tx.send(()).unwrap();
            release_rx.recv_timeout(TIMEOUT).unwrap();
            socket.write_all(&empty_snapshot()).unwrap();
        });
        let worker =
            spawn_recovery(client(address), RecoveryJob::Snapshot { stream_id: STREAM }).unwrap();
        ready_rx.recv_timeout(TIMEOUT).unwrap();
        let pending = !worker.is_finished();
        release_tx.send(()).unwrap();
        let result = worker.join().unwrap();
        server.join().unwrap();
        assert!(pending);
        assert!(matches!(result, Ok(RecoveryResponse::Snapshot(_))));
    });
}

#[test]
fn silent_server_returns_timeout_and_worker_joins() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let server = scope.spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            let mut request = [0; 8];
            socket.read_exact(&mut request).unwrap();
            assert_eq!(request, SnapshotRequest::new(STREAM).to_bytes());
            assert_eq!(socket.read(&mut [0; 1]).unwrap(), 0);
        });
        let client = PlanckRecoveryClient::new(address, Duration::from_millis(250), 8, 8).unwrap();
        let result = spawn_recovery(client, RecoveryJob::Snapshot { stream_id: STREAM })
            .unwrap()
            .join()
            .unwrap();
        server.join().unwrap();
        assert!(match result {
            Err(RecoveryClientError::Deadline) => true,
            Err(RecoveryClientError::Io(error)) => matches!(
                error.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ),
            _ => false,
        });
    });
}
