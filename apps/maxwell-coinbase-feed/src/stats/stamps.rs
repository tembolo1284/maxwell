//! Inspect accepted envelope timestamps in arrival order, per session.
use super::{Kind, Observation};

#[derive(Default)]
pub(super) struct Audit {
    depth: Channel,
    beats: Channel,
}

#[derive(Default)]
struct Channel {
    last: Option<i128>,
    samples: u64,
    ahead: u64,
    max_ahead: i128,
    equal: u64,
    back: u64,
    max_back: i128,
}

impl Audit {
    pub(super) fn observe(&mut self, wall: u64, s: Observation) {
        let c = match s.kind {
            Kind::Snapshot | Kind::Update => &mut self.depth,
            Kind::Heartbeat => &mut self.beats,
            Kind::Ack => return,
        };
        // Invert the exact receive-minus-exchange difference from Watch.
        let stamp = i128::from(wall) - s.offset_ns;
        c.samples += 1;
        if s.offset_ns < 0 {
            c.ahead += 1;
            c.max_ahead = c.max_ahead.max(-s.offset_ns);
        }
        if let Some(old) = c.last.replace(stamp) {
            c.equal += u64::from(old == stamp);
            c.back += u64::from(old > stamp);
            c.max_back = c.max_back.max(old - stamp);
        }
    }
    pub(super) fn report(&self, id: u64, product: &str) {
        for (name, c) in [("depth", &self.depth), ("heartbeat", &self.beats)] {
            eprintln!(
                "STAMP session={id} channel={name} samples={} ahead={} max_ahead_ns={} equal={} regressions={} max_back_ns={} status={} product={product}",
                c.samples,
                c.ahead,
                c.max_ahead,
                c.equal,
                c.back,
                c.max_back,
                c.status()
            );
        }
    }
}
impl Channel {
    fn status(&self) -> &'static str {
        if self.samples == 0 {
            "empty"
        } else if self.back > 0 || self.max_ahead >= 50_000_000 {
            "review"
        } else {
            "observed"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Kind::*;
    fn obs(kind: Kind, offset_ns: i128) -> Observation {
        Observation {
            kind,
            offset_ns,
            changes: 0,
        }
    }

    #[test]
    fn persistent_lead_without_a_clock_step() {
        let mut a = Audit::default();
        for wall in [1, 2, 3] {
            a.observe(wall, obs(Update, -632_000_000));
        }
        assert_eq!(
            (a.depth.ahead, a.depth.max_ahead, a.depth.back),
            (3, 632_000_000, 0)
        );
        assert_eq!(a.depth.status(), "review");
        assert_eq!(a.beats.status(), "empty");
    }
    #[test]
    fn channels_and_acks_do_not_mix() {
        let mut a = Audit::default();
        a.observe(100, obs(Snapshot, 0));
        a.observe(101, obs(Heartbeat, 50));
        a.observe(102, obs(Ack, -500_000_000));
        a.observe(103, obs(Update, 3));
        assert_eq!((a.depth.samples, a.depth.equal, a.depth.ahead), (2, 1, 0));
        assert_eq!((a.beats.samples, a.beats.back), (1, 0));
        assert_eq!(a.depth.status(), "observed");
    }
    #[test]
    fn source_regression_with_advancing_receipt() {
        let mut a = Audit::default();
        for (wall, d) in [(100, 0), (110, 15), (120, 26)] {
            a.observe(wall, obs(Heartbeat, d));
        }
        assert_eq!((a.beats.back, a.beats.max_back), (2, 5));
        assert_eq!(a.beats.status(), "review");
    }
    #[test]
    fn threshold_and_reset() {
        let mut a = Audit::default();
        a.observe(0, obs(Update, -49_999_999));
        assert_eq!(a.depth.status(), "observed");
        a.observe(1, obs(Update, -50_000_000));
        assert_eq!(a.depth.status(), "review");
        assert_eq!(Audit::default().depth.status(), "empty");
    }
}
