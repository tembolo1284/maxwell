use super::*;
fn sample(kind: Kind, changes: usize, offset_ns: i128) -> Observation {
    Observation {
        kind,
        changes,
        offset_ns,
    }
}
#[test]
fn snapshot_cost_and_control_traffic_stay_out_of_updates() {
    let mut s = Stats::new();
    for (kind, n, us) in [
        (Kind::Snapshot, 39000, 9000),
        (Kind::Ack, 0, 40),
        (Kind::Ack, 0, 41),
        (Kind::Update, 8, 5),
        (Kind::Heartbeat, 0, 50),
    ] {
        s.record(
            10_000_000_000,
            sample(kind, n, 0),
            Duration::ZERO,
            Duration::from_micros(us),
        );
    }
    assert_eq!((s.frames, s.acks, s.levels, s.changes), (5, 2, 39000, 8));
    assert_eq!(
        (s.snapshot.max(), s.update.max()),
        (Some(9000000), Some(5000))
    );
    assert_eq!(
        (
            s.update.count(),
            s.data_offset.count(),
            s.beat_offset.count()
        ),
        (1, 1, 1)
    );
}

#[test]
fn signed_bounds_and_independent_channels() {
    let mut s = Stats::new();
    for offset in [1 - ZERO, -1_200_000, ZERO - 1] {
        s.record(
            10_000_000_000,
            sample(Kind::Update, 1, offset),
            Duration::ZERO,
            Duration::ZERO,
        );
    }
    let line = dist(7, "data", &s.data_offset, ZERO);
    assert!(line.contains("min=-2999999999 p50_le=-1000000"));
    assert!(line.ends_with("max=2999999999 overflow=0"));
    assert_eq!(
        dist(7, "beat", &s.beat_offset, ZERO),
        "DIST session=7 metric=beat n=0"
    );
}

#[test]
fn bucket_edges_and_overflow() {
    let mut h = Histogram::new([10, 20, 30]).unwrap();
    for x in 1..=1000 {
        h.record(match x {
            1..=500 => 10,
            501..=950 => 11,
            951..=990 => 22,
            _ => 81,
        });
    }
    assert_eq!(
        dist(5, "x", &h, 0),
        "DIST session=5 metric=x n=1000 min=10 p50_le=10 p95_le=20 p99_le=30 p999_le=81 max=81 overflow=10"
    );
}

#[test]
fn jitter_resets_and_counts_early_and_late() {
    for _ in 0..2 {
        let mut s = Stats::new();
        for ms in [100, 1099, 2101] {
            s.record(
                10_000_000_000,
                sample(Kind::Heartbeat, 0, 0),
                Duration::from_millis(ms),
                Duration::ZERO,
            );
        }
        assert_eq!(
            (s.jitter.count(), s.jitter.min(), s.jitter.max()),
            (2, Some(1000000), Some(2000000))
        );
    }
}

#[test]
fn relative_clock_error_latches_at_threshold() {
    let mut s = Stats::new();
    for i in 0..3 {
        s.clock(Duration::from_secs(i), 377000000 + i * 1000000000);
    }
    assert!(!s.alert());
    s.clock(Duration::from_secs(3), 3367000000);
    assert_eq!(s.drift, -10000000);
    s.clock(Duration::from_secs(4), 4377000000);
    assert_eq!(s.drift, 0);
    assert!(s.alert());
}
#[test]
fn small_backstep_alerts() {
    let mut s = Stats::new();
    s.clock(Duration::ZERO, 50);
    s.clock(Duration::from_nanos(1), 49);
    assert_eq!(s.backsteps, 1);
    assert!(s.alert());
}
#[test]
fn run_counts_and_rate_units() {
    let mut r = Run::default();
    assert_eq!(r.finish(true, false), "failed");
    assert_eq!(r.finish(true, true), "drill");
    assert_eq!(r.finish(false, true), "complete");
    assert_eq!((r.attempts, r.planned, r.errors), (3, 1, 1));
    assert_eq!(rate(7, 0), 0.0);
    assert_eq!(rate(7, 2000000000), 3.5);
}

#[test]
fn queue_peak_and_submit_time_are_per_session() {
    let mut s = Stats::new();
    for n in [1, 5, 2] {
        s.submitted(Duration::from_nanos(n), n as usize)
    }
    assert_eq!(
        (s.peak_queue, s.submit.count(), s.submit.max()),
        (5, 3, Some(5))
    );
    assert!(s.update.is_empty());
    let other = Stats::new();
    assert_eq!((other.peak_queue, other.submit.count()), (0, 0));
}
