use super::*;

fn top(id: u64, until: Instant) -> Top {
    Top {
        id,
        seq: 23,
        updates: 17,
        bid: 100_000_000,
        ask: 101_000_000,
        until,
    }
}
fn full(now: Instant) -> Board {
    Board {
        latest: [10, 13, 16].map(|id| Some(top(id, now + Duration::from_secs(2)))),
        ..Board::default()
    }
}
fn ids(b: &Board, at: Instant) -> [Option<u64>; 3] {
    b.fresh(at).map(|t| t.map(|v| v.id))
}

#[test]
fn exact_expiry_never_extended_by_sampling() {
    let t = Instant::now();
    let mut b = full(t);
    let end = t + Duration::from_millis(7);
    b.latest[1] = Some(top(13, end));
    assert_eq!(ids(&b, end - Duration::from_nanos(1))[1], Some(13));
    assert_eq!(ids(&b, end), [Some(10), None, Some(16)]);
    assert_eq!(ids(&b, t + Duration::from_secs(2)), [None; 3]);
}
#[test]
fn drill_is_bound_to_one_fresh_eth_session() {
    let t = Instant::now();
    let mut b = full(t);
    b.cut = Some(12);
    assert!(!b.update(1, 13, Some(top(13, t + Duration::from_secs(1))), t));
    b.cut = Some(13);
    assert!(!b.update(0, 10, None, t));
    assert!(!b.update(1, 13, Some(top(13, t + Duration::from_secs(1))), t));
    b.update(0, 10, Some(top(10, t + Duration::from_secs(1))), t);
    assert!(b.update(1, 13, Some(top(13, t + Duration::from_secs(1))), t));
    assert_eq!(ids(&b, t), [Some(10), None, Some(16)]);
    assert_eq!((b.cut, b.retired), (None, Some(13)));
    b.update(1, 14, Some(top(14, t + Duration::from_secs(1))), t);
    assert!(b.update(1, 13, Some(top(13, t + Duration::from_secs(1))), t));
    assert_eq!(ids(&b, t), [Some(10), Some(14), Some(16)]);
}
#[test]
fn lost_side_withdraws_only_its_own_slot() {
    let t = Instant::now();
    let mut b = full(t);
    assert!(!b.update(2, 16, None, t));
    assert_eq!(ids(&b, t), [Some(10), Some(13), None]);
}
#[test]
fn unwinding_attempt_clears_before_reuse() {
    let t = Instant::now();
    let b = Mutex::new(full(t));
    assert!(
        std::panic::catch_unwind(|| {
            let _slot = Slot(&b, 0);
            panic!("worker failure")
        })
        .is_err()
    );
    assert_eq!(ids(&b.lock().unwrap(), t), [None, Some(13), Some(16)]);
}
#[test]
fn stop_is_terminal() {
    let t = Instant::now();
    let mut b = full(t);
    b.shutdown();
    assert!(b.update(2, 16, Some(top(16, t + Duration::from_secs(1))), t));
    assert_eq!(ids(&b, t), [None; 3]);
}
#[test]
fn recovery_requires_a_new_readiness_interval() {
    let mut s = Readiness::default();
    let mut at = Instant::now();
    for _ in 0..2 {
        assert!(!s.stable(at, true));
        at += Duration::from_millis(999);
        assert!(!s.stable(at, true));
        at += Duration::from_millis(1);
        assert!(s.stable(at, true));
        assert!(!s.stable(at, false));
    }
}
#[test]
fn invalid_windows_and_session_overflow_fail_before_connect() {
    for (first, seconds) in [(1, 7), (1, 1801), (u64::MAX - 7, 8)] {
        assert!(run(first, seconds, true, None).is_err());
    }
}
#[test]
fn report_carries_exact_prices_or_no_quote() {
    assert_eq!(render(None), "-");
    assert_eq!(
        render(Some(top(42, Instant::now()))),
        "42:23:17:100000000:101000000"
    );
}

#[test]
fn measure_only_first_fresh_replacement() {
    let t = Instant::now();
    let mut b = full(t);
    b.cut = Some(13);
    assert!(b.update(1, 13, b.latest[1], t));
    let r = t + Duration::from_millis(750);
    b.update(1, 14, None, r);
    b.update(1, 14, Some(top(14, r)), r);
    assert_eq!(b.recovery, None);
    let fresh = Some(top(14, r + Duration::from_secs(1)));
    b.update(1, 14, fresh, r);
    b.update(1, 14, fresh, r + Duration::from_millis(10));
    assert_eq!(b.recovery, Some((14, Duration::from_millis(750))));
}
