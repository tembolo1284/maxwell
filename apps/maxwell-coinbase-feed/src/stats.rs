//! One owner per subscription attempt. Render only on exit.
use maxwell_coinbase::watch::{Kind, Observation};
use maxwell_metrics::Histogram;
use std::time::{Duration, Instant};

mod stamps;
type Timing = Histogram<864>;
type Offset = Histogram<6001>;
const ZERO: i128 = 3_000_000_000;

pub(super) fn timing() -> Timing {
    Histogram::new(std::array::from_fn(|i| (32 + (i % 32) as u64) << (i / 32)))
        .expect("timing bounds")
}
fn offsets() -> Box<Offset> {
    Box::new(Histogram::new(std::array::from_fn(|i| i as u64 * 1_000_000)).expect("offset bounds"))
}
fn dist<const N: usize>(id: u64, name: &str, h: &Histogram<N>, bias: i128) -> String {
    let s = h.snapshot();
    let label = format!("DIST session={id} metric={name} n={}", s.count);
    if s.count == 0 {
        return label;
    }
    let val = |x: Option<u64>| i128::from(x.expect("nonempty histogram")) - bias;
    format!(
        "{label} min={} p50_le={} p95_le={} p99_le={} p999_le={} max={} overflow={}",
        val(s.min),
        val(s.p50()),
        val(s.p95()),
        val(s.p99()),
        val(s.p999()),
        val(s.max),
        s.overflow
    )
}

#[derive(Default)]
pub struct Run {
    attempts: u32,
    planned: u32,
    errors: u32,
}
impl Run {
    pub fn finish(&mut self, cut: bool, ok: bool) -> &'static str {
        self.attempts += 1;
        if !ok {
            self.errors += 1;
            "failed"
        } else if cut {
            self.planned += 1;
            "drill"
        } else {
            "complete"
        }
    }
    pub fn report(&self, ok: bool, product: &str) {
        eprintln!(
            "RUN attempts={} reconnects={} planned={} errors={} ok={ok} product={product}",
            self.attempts,
            self.attempts.saturating_sub(1),
            self.planned,
            self.errors
        );
    }
}

pub struct Stats {
    stamps: stamps::Audit,
    pub start: Option<Instant>,
    frames: u64,
    changes: u64,
    levels: u64,
    acks: u64,
    snapshot: Timing,
    update: Timing,
    submit: Timing,
    peak_queue: usize,
    jitter: Timing,
    data_offset: Box<Offset>,
    beat_offset: Box<Offset>,
    beat: Option<Duration>,
    initial: Option<i128>,
    previous: Option<u64>,
    backsteps: u64,
    drift: i128,
    peak: u128,
}
fn ns(t: Duration) -> u64 {
    t.as_nanos().min(u128::from(u64::MAX)) as u64
}
fn rate(n: u64, elapsed: u64) -> f64 {
    if elapsed == 0 {
        0.0
    } else {
        n as f64 * 1e9 / elapsed as f64
    }
}

impl Stats {
    pub fn new() -> Self {
        Self {
            stamps: stamps::Audit::default(),
            start: None,
            frames: 0,
            changes: 0,
            levels: 0,
            acks: 0,
            snapshot: timing(),
            update: timing(),
            submit: timing(),
            peak_queue: 0,
            jitter: timing(),
            data_offset: offsets(),
            beat_offset: offsets(),
            beat: None,
            initial: None,
            previous: None,
            backsteps: 0,
            drift: 0,
            peak: 0,
        }
    }
    pub fn submitted(&mut self, elapsed: Duration, pending: usize) {
        self.submit.record(ns(elapsed));
        self.peak_queue = self.peak_queue.max(pending);
    }
    pub fn clock(&mut self, at: Duration, wall: u64) {
        let delta = i128::from(wall) - at.as_nanos() as i128;
        self.drift = delta - *self.initial.get_or_insert(delta);
        self.peak = self.peak.max(self.drift.unsigned_abs());
        if self.previous.replace(wall).is_some_and(|p| wall < p) {
            self.backsteps += 1;
        }
    }
    fn alert(&self) -> bool {
        self.peak >= 10_000_000 || self.backsteps != 0
    }
    pub fn record(&mut self, wall: u64, s: Observation, at: Duration, cost: Duration) {
        self.stamps.observe(wall, s);
        self.frames += 1;
        let offset = (s.offset_ns + ZERO) as u64;
        match s.kind {
            Kind::Snapshot => {
                self.levels = s.changes as u64;
                self.snapshot.record(ns(cost));
            }
            Kind::Update => {
                self.changes += s.changes as u64;
                self.update.record(ns(cost));
                self.data_offset.record(offset);
            }
            Kind::Ack => self.acks += 1,
            Kind::Heartbeat => {
                self.beat_offset.record(offset);
                if let Some(last) = self.beat.replace(at) {
                    self.jitter.record(ns(at - last).abs_diff(1_000_000_000));
                }
            }
        }
    }
    pub fn report(&self, id: u64, status: &str, product: &str) {
        let dt = self.start.map_or(0, |t| ns(t.elapsed()));
        self.stamps.report(id, product);
        if !self.submit.is_empty() {
            eprintln!(
                "FLOW session={id} product={product} peak_queue={} capacity={}",
                self.peak_queue,
                super::output::CAP
            );
            eprintln!(
                "{} product={product}",
                dist(id, "submit_ns", &self.submit, 0)
            );
        }
        let updates = self.update.count();
        eprintln!(
            "SESSION session={id} status={status} elapsed_ns={dt} frames={} acks={} snapshot_levels={} updates={updates} changes={} beats={} frames_s={:.2} updates_s={:.2} changes_s={:.2} drift_ns={} peak_drift_ns={} wall_backsteps={} clock_alert={} product={product}",
            self.frames,
            self.acks,
            self.levels,
            self.changes,
            self.beat_offset.count(),
            rate(self.frames, dt),
            rate(updates, dt),
            rate(self.changes, dt),
            self.drift,
            self.peak,
            self.backsteps,
            self.alert()
        );
        for (name, h) in [
            ("snapshot_ns", &self.snapshot),
            ("update_ns", &self.update),
            ("jitter_ns", &self.jitter),
        ] {
            eprintln!("{} product={product}", dist(id, name, h, 0));
        }
        for (name, h) in [
            ("update_offset_ns", &self.data_offset),
            ("beat_offset_ns", &self.beat_offset),
        ] {
            eprintln!("{} product={product}", dist(id, name, h, ZERO));
        }
    }
}

#[cfg(test)]
mod tests;
