//! Owner-thread recovery driver tests using the real TCP worker.
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

use maxwell_book::{BookConfig, BookManager};
use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, Price, Quantity, SessionId, StreamId,
};
use maxwell_planck::planck_wire::{SnapshotBegin, SnapshotEnd, SnapshotRequest};

use crate::recovery_coordinator::{RecoveryCoordinator, RecoveryState};
use crate::tcp_recovery_config::TcpRecoveryConfig;
use crate::tcp_recovery_runtime::TcpRecoveryRuntime;

const BUDGET: Duration = Duration::from_secs(5);

fn feed() -> FeedId {
    FeedId::new(StreamId::new(2), SessionId::new(1))
}

fn books() -> BookManager {
    let mut books = BookManager::new(BookConfig::new(256, 8, 3)).unwrap();
    let instrument = Instrument::new(InstrumentConfig {
        id: InstrumentId::new(1),
        price_scale: 0,
        quantity_scale: 0,
        tick_size: Price::new(1),
        lot_size: Quantity::new(1),
        min_price: Price::new(0),
        max_price: Price::new(255),
        min_quantity: Quantity::new(1),
        max_quantity: Quantity::new(1000),
    })
    .unwrap();
    books.register(instrument, feed()).unwrap();
    books
}

fn driver(config: TcpRecoveryConfig, timeout: Duration) -> TcpRecoveryRuntime {
    let coordinator = RecoveryCoordinator::new(config, feed(), 2, 20, 20).unwrap();
    TcpRecoveryRuntime::new(coordinator, config, timeout).unwrap()
}

#[test]
fn snapshot_worker_completes_and_returns_ready_candidate() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let config = TcpRecoveryConfig::new(listener.local_addr().unwrap());
    let mut runtime = driver(config, BUDGET);
    let books = books();
    assert_eq!(
        runtime.poll(&books).unwrap(),
        RecoveryState::WaitingSnapshot
    );
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(BUDGET)).unwrap();
        socket.set_write_timeout(Some(BUDGET)).unwrap();
        let expected = SnapshotRequest::new(2).to_bytes();
        let mut received = vec![0; expected.len()];
        socket.read_exact(&mut received).unwrap();
        assert_eq!(received.as_slice(), expected.as_slice());
        socket
            .write_all(
                &SnapshotBegin {
                    stream_id: 2,
                    venue: maxwell_planck::planck_wire::VenueId {
                        history_high: 1,
                        history_low: 2,
                        generation: 3,
                    },
                    epoch: 4,
                    last_sequence: 42,
                    orders: 0,
                }
                .to_bytes(),
            )
            .unwrap();
        socket
            .write_all(
                &SnapshotEnd {
                    stream_id: 2,
                    last_sequence: 42,
                }
                .to_bytes(),
            )
            .unwrap();
    });
    let start = Instant::now();
    while runtime.poll(&books).unwrap() != RecoveryState::Ready {
        assert!(start.elapsed() < BUDGET);
        thread::sleep(Duration::from_millis(1));
    }
    server.join().unwrap();
    assert_eq!(runtime.observed_watermark(), 42);
    let (_, next) = runtime.into_ready().unwrap().finish().unwrap();
    assert_eq!(next.raw(), 43);
}

#[test]
fn zero_attempt_budget_is_rejected() {
    let config = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
    let coordinator = RecoveryCoordinator::new(config, feed(), 2, 20, 20).unwrap();
    assert!(TcpRecoveryRuntime::new(coordinator, config, Duration::ZERO).is_err());
}

#[test]
fn unfinished_candidate_cannot_be_committed() {
    let config = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
    assert!(driver(config, BUDGET).into_ready().is_err());
}

#[test]
fn watermark_is_recorded_before_dispatch() {
    let config = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
    let mut runtime = driver(config, BUDGET);
    runtime.observe(50).unwrap();
    assert_eq!(runtime.observed_watermark(), 50);
    assert_eq!(runtime.state(), RecoveryState::NeedSnapshot);
    runtime.abort();
}

#[test]
fn expired_attempt_fails_without_dispatch() {
    let config = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
    let mut runtime = driver(config, Duration::from_nanos(1));
    thread::sleep(Duration::from_millis(1));
    assert!(runtime.poll(&books()).is_err());
    assert_eq!(runtime.state(), RecoveryState::Failed);
    runtime.abort();
}
