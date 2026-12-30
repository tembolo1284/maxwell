//! TCP recovery client integration tests using isolated loopback listeners.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::Duration;

use maxwell_planck::planck_wire::{
    MdAddOrder, MdDeleted, MdExecuted, MdMessage, RecoveryRejectReason, RecoveryRejected,
    ReplayBegin, ReplayRequest, Side, SnapshotBegin, SnapshotEnd, SnapshotRequest,
};
use maxwell_server::planck_recovery::{PlanckRecoveryClient, RecoveryClientError};

const STREAM: u16 = 2;
const TIMEOUT: Duration = Duration::from_secs(3);

fn serve<T>(request: &[u8], response: &[u8], run: impl FnOnce(SocketAddr) -> T) -> T {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            socket.set_write_timeout(Some(TIMEOUT)).unwrap();
            let mut received = vec![0; request.len()];
            socket.read_exact(&mut received).unwrap();
            assert_eq!(received, request);
            socket.write_all(response).unwrap();
        });
        let result = run(address);
        worker.join().unwrap();
        result
    })
}

fn client(address: SocketAddr) -> PlanckRecoveryClient {
    PlanckRecoveryClient::new(address, TIMEOUT, 8, 8).unwrap()
}

fn order(id: u64, qty: u32) -> MdAddOrder {
    MdAddOrder {
        symbol_id: 1,
        side: Side::Buy,
        order_id: id,
        price: 100,
        qty,
        timestamp: id,
    }
}

fn begin(orders: u32) -> SnapshotBegin {
    SnapshotBegin {
        stream_id: STREAM,
        venue: maxwell_planck::planck_wire::VenueId {
            history_high: 1,
            history_low: 2,
            generation: 3,
        },
        epoch: 4,
        last_sequence: 42,
        orders,
    }
}

fn end() -> SnapshotEnd {
    SnapshotEnd {
        stream_id: STREAM,
        last_sequence: 42,
    }
}

fn snapshot_response(
    response: &[u8],
) -> Result<maxwell_server::planck_recovery::PlanckSnapshot, RecoveryClientError> {
    serve(
        &SnapshotRequest::new(STREAM).to_bytes(),
        response,
        |address| client(address).snapshot(STREAM),
    )
}

#[test]
fn snapshot_preserves_order_priority() {
    let orders = [order(9, 12), order(3, 7)];
    let mut response = begin(2).to_bytes().to_vec();
    for row in orders {
        response.extend_from_slice(&row.to_bytes());
    }
    response.extend_from_slice(&end().to_bytes());
    let snapshot = snapshot_response(&response).unwrap();
    assert_eq!(snapshot.stream_id, STREAM);
    assert_eq!(snapshot.last_sequence, 42);
    assert_eq!(snapshot.orders, orders);
}

#[test]
fn empty_snapshot_is_valid() {
    let mut response = begin(0).to_bytes().to_vec();
    response.extend_from_slice(&end().to_bytes());
    assert!(snapshot_response(&response).unwrap().orders.is_empty());
}

#[test]
fn snapshot_rejects_capacity() {
    assert!(matches!(
        snapshot_response(&begin(9).to_bytes()),
        Err(RecoveryClientError::Capacity)
    ));
}

#[test]
fn snapshot_rejects_wrong_stream() {
    let response = SnapshotBegin {
        stream_id: STREAM + 1,
        ..begin(0)
    }
    .to_bytes();
    assert!(matches!(
        snapshot_response(&response),
        Err(RecoveryClientError::Invalid(_))
    ));
}

#[test]
fn snapshot_rejects_mismatched_end() {
    let mut response = begin(0).to_bytes().to_vec();
    response.extend_from_slice(
        &SnapshotEnd {
            last_sequence: 43,
            ..end()
        }
        .to_bytes(),
    );
    assert!(matches!(
        snapshot_response(&response),
        Err(RecoveryClientError::Invalid(_))
    ));
}

#[test]
fn snapshot_rejects_zero_quantity() {
    let mut response = begin(1).to_bytes().to_vec();
    response.extend_from_slice(&order(1, 0).to_bytes());
    assert!(matches!(
        snapshot_response(&response),
        Err(RecoveryClientError::Invalid(_))
    ));
}

#[test]
fn snapshot_rejects_truncated_payload() {
    let mut response = begin(1).to_bytes().to_vec();
    response.extend_from_slice(&order(1, 2).to_bytes()[..10]);
    assert!(
        matches!(snapshot_response(&response), Err(RecoveryClientError::Io(error)) if error.kind() == std::io::ErrorKind::UnexpectedEof)
    );
}

#[test]
fn snapshot_rejects_bad_header() {
    assert!(matches!(
        snapshot_response(&[4, 0, 0x7f, 0]),
        Err(RecoveryClientError::Wire(_))
    ));
}

#[test]
fn venue_rejection_is_preserved() {
    let response = RecoveryRejected {
        reason: RecoveryRejectReason::Busy,
    }
    .to_bytes();
    assert!(matches!(
        snapshot_response(&response),
        Err(RecoveryClientError::Rejected(RecoveryRejectReason::Busy))
    ));
}

#[test]
fn replay_accepts_partial_response_with_all_event_types() {
    let add = order(1, 10);
    let executed = MdExecuted {
        symbol_id: 1,
        order_id: 1,
        match_id: 5,
        qty: 2,
        price: 100,
        timestamp: 2,
    };
    let deleted = MdDeleted {
        symbol_id: 1,
        order_id: 1,
        timestamp: 3,
    };
    let mut response = ReplayBegin {
        stream_id: STREAM,
        venue: maxwell_planck::planck_wire::VenueId {
            history_high: 1,
            history_low: 2,
            generation: 3,
        },
        epoch: 4,
        first_sequence: 43,
        count: 3,
    }
    .to_bytes()
    .to_vec();
    response.extend_from_slice(&add.to_bytes());
    response.extend_from_slice(&executed.to_bytes());
    response.extend_from_slice(&deleted.to_bytes());
    let replay = serve(
        &ReplayRequest::new(STREAM, 43, 8).to_bytes(),
        &response,
        |address| client(address).replay(STREAM, 43, 8),
    )
    .unwrap();
    assert_eq!(replay.stream_id, STREAM);
    assert_eq!(replay.first_sequence, 43);
    assert_eq!(
        replay.messages,
        [
            MdMessage::AddOrder(add),
            MdMessage::Executed(executed),
            MdMessage::Deleted(deleted)
        ]
    );
}

#[test]
fn replay_rejects_wrong_sequence_or_count() {
    for (first_sequence, count) in [(44, 1), (43, 0), (43, 9)] {
        let response = ReplayBegin {
            stream_id: STREAM,
            venue: maxwell_planck::planck_wire::VenueId {
                history_high: 1,
                history_low: 2,
                generation: 3,
            },
            epoch: 4,
            first_sequence,
            count,
        }
        .to_bytes();
        let result = serve(
            &ReplayRequest::new(STREAM, 43, 8).to_bytes(),
            &response,
            |address| client(address).replay(STREAM, 43, 8),
        );
        assert!(matches!(result, Err(RecoveryClientError::Invalid(_))));
    }
}

#[test]
fn invalid_limits_and_ranges_fail_before_connecting() {
    let address = "127.0.0.1:0".parse().unwrap();
    assert!(PlanckRecoveryClient::new(address, Duration::ZERO, 8, 8).is_err());
    assert!(PlanckRecoveryClient::new(address, TIMEOUT, 0, 8).is_err());
    assert!(PlanckRecoveryClient::new(address, TIMEOUT, 8, 0).is_err());
    let client = client(address);
    for (first, count) in [(0, 1), (1, 0), (u64::MAX, 1)] {
        assert!(matches!(
            client.replay(STREAM, first, count),
            Err(RecoveryClientError::Invalid(_))
        ));
    }
    assert!(matches!(
        client.replay(STREAM, 1, 9),
        Err(RecoveryClientError::Capacity)
    ));
}

#[test]
fn silent_server_times_out() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(TIMEOUT)).unwrap();
            let mut request = [0; 8];
            socket.read_exact(&mut request).unwrap();
            assert_eq!(request, SnapshotRequest::new(STREAM).to_bytes());
            // Keep the connection open until the client times out and closes it.
            assert_eq!(socket.read(&mut [0; 1]).unwrap(), 0);
        });
        let result = PlanckRecoveryClient::new(address, Duration::from_millis(250), 8, 8)
            .unwrap()
            .snapshot(STREAM);
        assert!(match result {
            Err(RecoveryClientError::Deadline) => true,
            Err(RecoveryClientError::Io(error)) => matches!(
                error.kind(),
                std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock
            ),
            _ => false,
        });
        worker.join().unwrap();
    });
}

#[test]
fn v5_tcp_vectors() {
    let req = include_bytes!("../../../tests/fixtures/planck/v5/snapshot_request.bin");
    let stream = include_bytes!("../../../tests/fixtures/planck/v5/recovery_snapshot_stream.bin");
    let s = serve(req, stream, |addr| client(addr).snapshot(2)).unwrap();
    assert_eq!((s.last_sequence, s.orders.len()), (0x010203040506, 2));
    assert_eq!(s.start.venue.generation, 3);
    assert_eq!(s.start.epoch, 0x2122232425262728);
    let req = include_bytes!("../../../tests/fixtures/planck/v5/replay_request.bin");
    let head = include_bytes!("../../../tests/fixtures/planck/v5/replay_begin.bin");
    assert_eq!(head.len(), 56);
    let mut reply = head.to_vec();
    reply.extend_from_slice(
        &include_bytes!("../../../tests/fixtures/planck/v5/md_packet.bin")[48..],
    );
    let r = serve(req, &reply, |addr| {
        PlanckRecoveryClient::new(addr, TIMEOUT, 8, 512)
            .unwrap()
            .replay(2, 0x010203040507, 300)
    })
    .unwrap();
    assert_eq!(r.start, s.start);
    assert_eq!(r.messages.len(), 3);
}

#[test]
fn v5_tcp_rejects_old_headers() {
    let mut b = begin(0).to_bytes();
    assert_eq!(b.len(), 56);
    assert!(snapshot_response(&b[..55]).is_err());
    b[0] = 24;
    assert!(matches!(
        snapshot_response(&b[..24]),
        Err(RecoveryClientError::Wire(_))
    ));
    let mut r = include_bytes!("../../../tests/fixtures/planck/v5/replay_begin.bin").to_vec();
    r[0] = 24;
    assert!(matches!(
        serve(&ReplayRequest::new(2, 43, 1).to_bytes(), &r[..24], |addr| {
            client(addr).replay(2, 43, 1)
        }),
        Err(RecoveryClientError::Wire(_))
    ));
}
