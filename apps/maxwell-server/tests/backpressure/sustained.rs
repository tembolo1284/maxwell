use super::*;
use maxwell_core::OrderDeleted;
use std::time::Instant;

fn event(i: u64) -> EventEnvelope {
    let mut e = add(i);
    e.event = if (i - 1) % 128 < 64 {
        let buy = i.is_multiple_of(2);
        MarketEvent::OrderAdded(OrderAdded {
            order_id: OrderId::new(i),
            side: if buy { Side::Buy } else { Side::Sell },
            price: Price::new(if buy { 10000 } else { 11000 }),
            quantity: Quantity::new(10 * (1 + i % 19)),
        })
    } else {
        MarketEvent::OrderDeleted(OrderDeleted {
            order_id: OrderId::new(i - 64),
        })
    };
    e
}

struct Reader {
    q: ConnectionQueue,
    first: u64,
    seen: u64,
    peak: usize,
}

impl Reader {
    fn new(q: ConnectionQueue) -> Self {
        assert_eq!(q.capacity(), 16);
        Self {
            first: q.next_sequence().unwrap(),
            q,
            seen: 0,
            peak: 0,
        }
    }

    fn service(&mut self, s: &mut Server, t: MonotonicTimestamp) -> bool {
        let r = s
            .service_session(self.q.session_id(), &mut self.q, t)
            .unwrap();
        self.peak = self.peak.max(self.q.len());
        r.is_blocked()
    }

    fn read(&mut self, mut pop: impl FnMut(u64)) {
        while let Some(frame) = self.q.pop_front() {
            pop(self.seen + 1);
            assert_eq!(frame.transport_sequence, self.first + self.seen);
            self.seen += 1;
            let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = frame.message else {
                panic!("unexpected control or snapshot")
            };
            assert_eq!(p.sequence, self.seen);
            assert_eq!(p.payload, event(self.seen));
        }
    }

    fn flush(&mut self, s: &mut Server, t: MonotonicTimestamp, mut pop: impl FnMut(u64)) {
        self.read(&mut pop);
        assert!(!self.service(s, t));
        self.read(pop);
    }
}

fn check_book(s: &Server, n: u64) {
    let books = s.pipeline().books();
    books
        .book(instrument_id())
        .unwrap()
        .validate_consistency()
        .unwrap();
    let snap = books.capture_snapshot(instrument_id()).unwrap();
    assert_eq!(snap.last_sequence, Some(SequenceNumber::new(n)));
    let r = n % 128;
    let first = n - r + r.saturating_sub(64) + 1;
    assert_eq!(snap.orders.len() as u64, r.min(128 - r));
    for (id, o) in (first..).zip(snap.orders) {
        assert_eq!(o.order_id(), OrderId::new(id));
        assert_eq!(o.priority_sequence(), SequenceNumber::new(id));
        assert_eq!(o.quantity(), Quantity::new((id % 19 + 1) * 10));
        let (side, price) = if id % 2 == 1 {
            (Side::Sell, 11000)
        } else {
            (Side::Buy, 10000)
        };
        assert_eq!((o.side(), o.price()), (side, Price::new(price)));
    }
}

fn ranks(v: &mut [u64]) -> [u64; 4] {
    v.sort_unstable();
    [500usize, 950, 990, 999].map(|p| v[(p * v.len()).div_ceil(1000) - 1])
}

fn exercise(n: u64, stall: bool, rate: u64, report: bool) {
    drive::<false>(n, stall, rate, report);
}

fn drive<const TRACE: bool>(n: u64, stall: bool, rate: u64, report: bool) {
    let mut trace = Trace::<TRACE> {
        h: std::array::from_fn(|_| Histogram::new(TRACE)),
        sent: [(0, 0, 0); 32],
    };
    let mut cfg = ServerConfig::default();
    cfg.gateway.publisher.queue_capacity = 8;
    cfg.gateway.publisher.backpressure_policy = BackpressurePolicy::RejectPublication;
    let mut s = Server::new(cfg, feed()).unwrap();
    s.register_instrument(instrument()).unwrap();
    s.start_empty(timestamp(0)).unwrap();
    let mut a = Reader::new(activate(&mut s, session(), 1));
    let mut b = Reader::new(activate(&mut s, SessionId::new(2), 4));
    let mut work = Vec::with_capacity(if TRACE { 0 } else { n as usize });
    let mut lag = Vec::with_capacity(if TRACE { 0 } else { n as usize });
    let (mut retry, mut blocked) = (0_u64, 0_u64);
    let measure = TRACE && report && std::env::var_os("MAXWELL_SCHED").is_some();
    let initial = measure.then(guest_sample);
    let start = Instant::now();
    let ns = || u64::try_from(start.elapsed().as_nanos()).unwrap();
    for i in 1..=n {
        let due = ((i - 1) * 1_000_000_000).checked_div(rate).unwrap_or(0);
        let mut begin = ns();
        while begin < due {
            std::hint::spin_loop();
            begin = ns();
        }
        let t = timestamp(i + 10);
        let input = event(i);
        let submit = if TRACE { ns() } else { 0 };
        let outcome = s.ingest_event(input, t).unwrap();
        if TRACE {
            trace.h[0].add(ns() - submit);
            trace.sent[i as usize % 32] = (i, submit, due);
        }
        if outcome == RecoveryOutcome::PublicationPending {
            assert!(stall);
            assert_eq!(i, 25 + 24 * retry);
            assert_eq!(s.status().next_expected, SequenceNumber::new(i + 1));
            assert_eq!(s.status().publication_watermark, i - 1);
            assert!(!s.is_publishable());
            b.flush(&mut s, t, |k| trace.pop(k, 6, rate, ns));
            assert_eq!(b.seen, i - 1);
            assert_eq!(
                s.retry_publication().unwrap(),
                PublicationOutcome::Published { sequence: i }
            );
            retry += 1;
        } else {
            assert_eq!(outcome, RecoveryOutcome::Published { sequence: i });
        }
        assert!(!a.service(&mut s, t));
        a.read(|k| trace.pop(k, 4, rate, ns));
        assert_eq!(a.seen, i);
        blocked += u64::from(b.service(&mut s, t));
        if !stall {
            b.read(|k| trace.pop(k, 6, rate, ns));
            assert_eq!(b.seen, i);
        }
        let end = ns();
        if TRACE {
            trace.h[1].add(end - begin);
            if rate != 0 {
                trace.h[2].add(begin - due);
                trace.h[3].add(end - due);
            }
            continue;
        }
        work.push(end - begin);
        if rate != 0 {
            lag.push(end - due);
        }
    }
    b.flush(&mut s, timestamp(n + 11), |k| trace.pop(k, 6, rate, ns));
    let elapsed = ns();
    if let Some(first) = initial {
        let last = guest_sample();
        println!("\nGUEST {first} {last}");
    }
    assert_eq!((a.seen, b.seen), (n, n));
    assert!(s.is_publishable());
    assert_eq!(s.status().publication_watermark, n);
    assert_eq!(s.status().next_expected, SequenceNumber::new(n + 1));
    assert_eq!(retry, if stall { (n - 1) / 24 } else { 0 });
    assert_eq!(
        blocked,
        if stall {
            n / 24 * 8 + (n % 24).saturating_sub(16)
        } else {
            0
        }
    );
    let p = s.pipeline().gateway().publisher_stats();
    assert_eq!(p.publications_accepted, n);
    assert_eq!(p.publications_rejected, retry);
    assert_eq!(p.sink_failures, blocked);
    assert_eq!(
        (p.deliveries_enqueued, p.deliveries_dequeued),
        (2 * n, 2 * n)
    );
    assert_eq!(
        (
            p.deliveries_missed,
            p.deliveries_discarded,
            p.pending_deliveries()
        ),
        (0, 0, 0)
    );
    assert_eq!(a.peak, 1);
    assert_eq!(b.peak, if stall { n.min(16) as usize } else { 1 });
    assert_eq!(
        p.queue_high_watermark,
        if stall {
            n.saturating_sub(16).clamp(1, 8) as usize
        } else {
            1
        }
    );
    check_book(&s, n);
    if TRACE {
        if report {
            println!("\nTRIAL {rate} {stall} {n} {elapsed} {retry} {blocked}");
        }
        for (j, hist) in trace.h.iter().enumerate() {
            let paced = matches!(j, 2 | 3 | 5 | 7);
            let count = if paced && rate == 0 { 0 } else { n };
            assert_eq!(hist.bins.iter().sum::<u64>(), count);
            if report && count > 0 {
                println!("HIST {j} {:?}", hist.ranks(n));
            }
        }
    } else if report {
        let eps = n * 1_000_000_000 / elapsed;
        let peak = p.queue_high_watermark;
        let transport = b.peak;
        let service = ranks(&mut work);
        let delay = if lag.is_empty() {
            None
        } else {
            Some(ranks(&mut lag))
        };
        println!(
            "\nPRESSURE rate={rate} stall={stall} events={n} eps={eps} elapsed_ns={elapsed} blocked={blocked} retries={retry} pub_peak={peak} transport_peak={transport} work_ns={service:?} schedule_ns={delay:?}"
        );
    }
}

#[test]
fn boundaries() {
    for n in [1, 16, 17, 24, 25, 48, 49, 64, 65, 127, 128, 129, 192] {
        exercise(n, true, 0, false);
    }
}

#[test]
fn nearest_rank() {
    let mut data: Vec<u64> = (1..=1000).rev().collect();
    assert_eq!(ranks(&mut data), [500, 950, 990, 999]);
}

#[test]
fn sweep() {
    let Ok(case) = std::env::var("MAXWELL_PRESSURE") else {
        for stall in [false, true] {
            exercise(4160, stall, 0, false);
        }
        return;
    };
    let (mode, value) = case.split_once('/').unwrap();
    assert!(matches!(mode, "open" | "stall"));
    let rate: u64 = value.parse().unwrap();
    assert!(matches!(
        rate,
        0 | 50000 | 100000 | 250000 | 500000 | 1000000 | 2000000
    ));
    exercise(8256, mode == "stall", 0, false);
    exercise(524352, mode == "stall", rate, true);
}

// The pending event and at most 24 earlier events can coexist.
struct Trace<const ACTIVE: bool> {
    h: [Histogram; 8],
    sent: [(u64, u64, u64); 32],
}

impl<const ACTIVE: bool> Trace<ACTIVE> {
    fn pop(&mut self, k: u64, lane: usize, rate: u64, clock: impl FnOnce() -> u64) {
        if ACTIVE {
            let now = clock();
            let (id, submit, due) = self.sent[k as usize % 32];
            assert_eq!(id, k);
            self.h[lane].add(now - submit);
            if rate != 0 {
                self.h[lane + 1].add(now - due);
            }
        }
    }
}

// Exact through 2047 ns, then 1024 bins per power of two.
struct Histogram {
    bins: Vec<u64>,
    max: u64,
}

impl Histogram {
    fn new(active: bool) -> Self {
        Self {
            bins: vec![0; if active { 55 * 1024 } else { 0 }],
            max: 0,
        }
    }

    fn add(&mut self, ns: u64) {
        let shift = ns.checked_ilog2().unwrap_or(0).saturating_sub(10) as usize;
        self.bins[shift * 1024 + (ns >> shift) as usize] += 1;
        self.max = self.max.max(ns);
    }

    fn ranks(&self, n: u64) -> [u64; 5] {
        let mut result = [self.max; 5];
        let mut total = 0_u64;
        let mut next = 0;
        for (i, c) in self.bins.iter().enumerate() {
            total += *c;
            let shift = (i / 1024).saturating_sub(1);
            let upper = (((i - shift * 1024) as u64) << shift) | ((1_u64 << shift) - 1);
            while next < 4 && total >= (n * [500, 950, 990, 999][next]).div_ceil(1000) {
                result[next] = upper.min(self.max);
                next += 1;
            }
        }
        assert_eq!(next, 4);
        result
    }
}

#[test]
fn buckets() {
    let mut h = Histogram::new(true);
    for v in [0, 1023, 2047, 2048, 4096, 8191, u64::MAX] {
        h.add(v);
    }
    assert_eq!(h.ranks(7), [2049, u64::MAX, u64::MAX, u64::MAX, u64::MAX]);
}

#[test]
fn long_trial() {
    let Ok(case) = std::env::var("MAXWELL_TRIAL") else {
        for n in [1, 16, 17, 24, 25, 32, 49, 129] {
            drive::<true>(n, true, 2_000_000, false);
            drive::<true>(n, false, 0, false);
        }
        return;
    };
    let (mode, value) = case.split_once('/').unwrap();
    let stall = mode == "stall";
    let rate = value.parse::<u64>().unwrap();
    assert!(
        matches!(mode, "open" | "stall") && matches!(rate, 0 | 1_000_000 | 2_000_000 | 3_000_000)
    );
    drive::<true>(65_600, stall, rate, false);
    drive::<true>(8_388_672, stall, rate, true);
}

// Opt-in Linux counters for the actual test thread. Keep procfs outside the event loop.
fn guest_sample() -> String {
    let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("Cpus_allowed_list:"))
        .unwrap()
        .trim();
    let stats = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap();
    format!("{} {}", mask, stats.trim())
}

#[path = "threaded.rs"]
mod threaded;
