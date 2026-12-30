//! Recovery coordinator state-machine tests.
use crate::{
    planck_recovery::{PlanckReplay, PlanckSnapshot},
    recovery_coordinator::{RecoveryCoordinator, RecoveryState},
    recovery_worker::{RecoveryJob, RecoveryResponse},
    tcp_recovery_config::TcpRecoveryConfig,
};
use maxwell_book::{BookConfig, BookManager};
use maxwell_core::{
    FeedId, Instrument, InstrumentConfig, InstrumentId, Price, Quantity, SequenceNumber, SessionId,
    StreamId,
};
use maxwell_planck::{
    PlanckAdapter,
    planck_wire::{MdAddOrder, MdMessage, Side as WireSide},
};

fn feed() -> FeedId {
    FeedId::new(StreamId::new(2), SessionId::new(1))
}

fn instrument(id: u32) -> Instrument {
    Instrument::new(InstrumentConfig {
        id: InstrumentId::new(id),
        price_scale: 0,
        quantity_scale: 0,
        tick_size: Price::new(1),
        lot_size: Quantity::new(1),
        min_price: Price::new(0),
        max_price: Price::new(255),
        min_quantity: Quantity::new(1),
        max_quantity: Quantity::new(1000),
    })
    .unwrap()
}

fn config() -> BookConfig {
    BookConfig::new(256, 8, 3)
}

fn row(symbol_id: u16, order_id: u64) -> MdAddOrder {
    MdAddOrder {
        symbol_id,
        order_id,
        side: WireSide::Buy,
        price: 100,
        qty: 12,
        timestamp: 0,
    }
}

fn snapshot(last_sequence: u64, orders: Vec<MdAddOrder>) -> PlanckSnapshot {
    PlanckSnapshot {
        start: maxwell_planck::VenueStart {
            venue: maxwell_planck::planck_wire::VenueId {
                history_high: 1,
                history_low: 2,
                generation: 3,
            },
            epoch: 4,
        },
        stream_id: 2,
        last_sequence,
        orders,
    }
}
fn empty_manager() -> BookManager {
    let mut manager = BookManager::new(config()).unwrap();
    for id in 1..=3 {
        manager.register(instrument(id), feed()).unwrap();
    }
    manager
}

fn coordinator(observed: u64, limit: usize) -> RecoveryCoordinator {
    let mut cfg = TcpRecoveryConfig::new("127.0.0.1:30002".parse().unwrap());
    cfg.max_buffered_events = limit;
    cfg.replay_batch = 2;
    RecoveryCoordinator::new(cfg, feed(), 2, 20, observed).unwrap()
}
fn batch(first_sequence: u64, ids: &[u64]) -> RecoveryResponse {
    RecoveryResponse::Replay(PlanckReplay {
        start: maxwell_planck::VenueStart {
            venue: maxwell_planck::planck_wire::VenueId {
                history_high: 1,
                history_low: 2,
                generation: 3,
            },
            epoch: 4,
        },
        stream_id: 2,
        first_sequence,
        messages: ids
            .iter()
            .map(|&id| MdMessage::AddOrder(row(1, id)))
            .collect(),
    })
}
fn event(sequence: u64, id: u64) -> maxwell_core::EventEnvelope {
    PlanckAdapter::new(feed())
        .translate_message(sequence, &MdMessage::AddOrder(row(1, id)))
        .unwrap()
}
fn begin(c: &mut RecoveryCoordinator, books: &BookManager) {
    assert!(matches!(
        c.next_job().unwrap(),
        Some(RecoveryJob::Snapshot { stream_id: 2 })
    ));
    assert!(c.next_job().unwrap().is_none());
    c.accept(
        books,
        Ok(RecoveryResponse::Snapshot(snapshot(20, vec![row(1, 10)]))),
    )
    .unwrap();
}
#[test]
fn snapshot_alone_is_ready() {
    let mut c = coordinator(20, 8);
    let books = empty_manager();
    begin(&mut c, &books);
    assert_eq!(c.state(), RecoveryState::Ready);
    let (recovered, next) = c.finish().unwrap();
    assert_eq!(next, SequenceNumber::new(21));
    assert_eq!(
        recovered.book(InstrumentId::new(1)).unwrap().order_count(),
        1
    );
    assert_eq!(books.book(InstrumentId::new(1)).unwrap().order_count(), 0);
}
#[test]
fn partial_replay_and_live_overlap() {
    let mut c = coordinator(24, 8);
    let books = empty_manager();
    begin(&mut c, &books);
    assert!(matches!(
        c.next_job().unwrap(),
        Some(RecoveryJob::Replay {
            first_sequence: 21,
            count: 2,
            ..
        })
    ));
    c.push_live(event(24, 14)).unwrap();
    c.push_live(event(22, 12)).unwrap();
    c.push_live(event(22, 12)).unwrap();
    assert!(c.next_job().unwrap().is_none());
    c.accept(&books, Ok(batch(21, &[11]))).unwrap();
    assert!(matches!(
        c.next_job().unwrap(),
        Some(RecoveryJob::Replay {
            first_sequence: 23,
            count: 2,
            ..
        })
    ));
    c.accept(&books, Ok(batch(23, &[13]))).unwrap();
    let (recovered, next) = c.finish().unwrap();
    assert_eq!(next, SequenceNumber::new(25));
    assert_eq!(
        recovered.book(InstrumentId::new(1)).unwrap().order_count(),
        5
    );
}
#[test]
fn ready_can_return_to_catching_up() {
    let mut c = coordinator(20, 8);
    begin(&mut c, &empty_manager());
    c.observe(22).unwrap();
    assert_eq!(c.state(), RecoveryState::CatchingUp);
    c.push_live(event(22, 12)).unwrap();
    c.push_live(event(21, 11)).unwrap();
    assert_eq!(c.state(), RecoveryState::Ready);
    assert_eq!(c.finish().unwrap().1, SequenceNumber::new(23));
}
#[test]
fn overflow_is_terminal() {
    let mut c = coordinator(20, 1);
    c.next_job().unwrap();
    c.push_live(event(22, 12)).unwrap();
    assert!(c.push_live(event(23, 13)).is_err());
    assert_eq!(c.state(), RecoveryState::Failed);
    assert!(c.finish().is_err());
}
#[test]
fn worker_timeout_is_terminal() {
    let mut c = coordinator(20, 8);
    c.next_job().unwrap();
    assert!(
        c.accept(
            &empty_manager(),
            Err(crate::planck_recovery::RecoveryClientError::Deadline)
        )
        .is_err()
    );
    assert_eq!(c.state(), RecoveryState::Failed);
    assert!(c.next_job().is_err());
}
#[test]
fn stale_snapshot_is_rejected() {
    let mut c = coordinator(20, 8);
    c.next_job().unwrap();
    assert!(
        c.accept(
            &empty_manager(),
            Ok(RecoveryResponse::Snapshot(snapshot(19, vec![])))
        )
        .is_err()
    );
    assert_eq!(c.state(), RecoveryState::Failed);
}
#[test]
fn oversized_replay_is_rejected() {
    let mut c = coordinator(21, 8);
    let books = empty_manager();
    begin(&mut c, &books);
    c.next_job().unwrap();
    assert!(c.accept(&books, Ok(batch(21, &[11, 12]))).is_err());
    assert_eq!(c.state(), RecoveryState::Failed);
    assert_eq!(books.book(InstrumentId::new(1)).unwrap().order_count(), 0);
}
#[test]
fn unsolicited_response_is_rejected() {
    let mut c = coordinator(20, 8);
    assert!(c.accept(&empty_manager(), Ok(batch(21, &[11]))).is_err());
    assert_eq!(c.state(), RecoveryState::Failed);
}
#[test]
fn incomplete_attempt_cannot_finish() {
    let mut c = coordinator(21, 8);
    begin(&mut c, &empty_manager());
    assert!(c.finish().is_err());
}
#[test]
fn conflicting_duplicate_is_terminal() {
    let mut c = coordinator(20, 8);
    c.push_live(event(22, 12)).unwrap();
    assert!(c.push_live(event(22, 13)).is_err());
    assert_eq!(c.state(), RecoveryState::Failed);
}

#[test]
fn v5_epoch_learned_during_recovery() {
    let mut c = coordinator(20, 8);
    let id = snapshot(20, vec![]).start.venue;
    c.following.take(&id, 0);
    let mut live = c.following;
    begin(&mut c, &empty_manager());
    let mut other = live;
    other.take(&id, 5);
    assert!(!c.matches_live_start(&mut other));
    assert_eq!(other.epoch, 5);
    assert!(c.matches_live_start(&mut live));
    assert_eq!(live.epoch, 4);
}
#[test]
fn v5_recovery_refuses_changed_start() {
    let books = empty_manager();
    let mut c = coordinator(21, 8);
    let mut s = snapshot(20, vec![]);
    c.following.take(&s.start.venue, s.start.epoch);
    s.start.epoch += 1;
    c.next_job().unwrap();
    assert!(c.accept(&books, Ok(RecoveryResponse::Snapshot(s))).is_err());
    assert!(c.finish().is_err());

    let mut c = coordinator(21, 8);
    begin(&mut c, &books);
    c.next_job().unwrap();
    let RecoveryResponse::Replay(mut r) = batch(21, &[11]) else {
        unreachable!()
    };
    r.start.venue.generation += 1;
    assert!(c.accept(&books, Ok(RecoveryResponse::Replay(r))).is_err());
    assert!(c.finish().is_err());
}

#[test]
fn restart_overlap() {
    for id in [12, 99] {
        let books = empty_manager();
        let mut c = coordinator(22, 8);
        begin(&mut c, &books);
        c.next_job().unwrap();
        c.push_live(event(22, id)).unwrap();
        let result = c.accept(&books, Ok(batch(21, &[11, 12])));
        if id == 12 {
            result.unwrap();
            assert_eq!(c.finish().unwrap().1.raw(), 23);
        } else {
            assert!(result.is_err());
            assert!(c.finish().is_err());
        }
    }
}
