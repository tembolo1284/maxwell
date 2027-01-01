use super::*;

const MODES: [&str; 11] = [
    "timed",
    "input",
    "readers",
    "block",
    "burst",
    "cap4",
    "cap64",
    "plain",
    "relay",
    "relay-block",
    "pin",
];

#[derive(Default)]
struct Burst {
    left: u8,
    hits: u64,
}

impl Burst {
    fn get<T>(&mut self, rx: &Receiver<T>, block: bool, burst: bool) -> T {
        if burst
            && self.left > 0
            && let Ok(value) = rx.try_recv()
        {
            self.left -= 1;
            self.hits += 1;
            return value;
        }
        self.left = 15;
        if block {
            rx.recv().unwrap()
        } else {
            rx.recv_timeout(WAIT).unwrap()
        }
    }
}

#[test]
fn bounded_burst() {
    let (tx, rx) = sync_channel(33);
    for i in 0..33 {
        tx.send(i).unwrap();
    }
    let mut b = Burst::default();
    for i in 0..33 {
        assert_eq!(b.get(&rx, false, true), i);
    }
    assert_eq!(b.hits, 30);
}

fn counters(active: bool) -> [u64; 5] {
    if !active {
        return [0; 5];
    }
    let read = |name| std::fs::read_to_string(format!("/proc/thread-self/{name}")).unwrap();
    let mut v = [0; 5];
    for (dest, num) in v[..3].iter_mut().zip(read("schedstat").split_whitespace()) {
        *dest = num.parse().unwrap();
    }
    let status = read("status");
    for (dest, key) in v[3..]
        .iter_mut()
        .zip(["voluntary_ctxt_switches:", "nonvoluntary_ctxt_switches:"])
    {
        *dest = status
            .lines()
            .find_map(|s| s.strip_prefix(key))
            .unwrap()
            .trim()
            .parse()
            .unwrap();
    }
    v
}

fn meter(active: bool, mode: &str, role: usize) -> impl FnOnce() -> [u64; 5] {
    if active && mode == "pin" {
        let cpus = std::env::var("MAXWELL_CPUS").unwrap();
        let cpu = cpus.split(',').nth(role).unwrap();
        let tid = std::fs::read_link("/proc/thread-self").unwrap();
        let result = std::process::Command::new("taskset")
            .args(["-pc", cpu])
            .arg(tid.file_name().unwrap())
            .output()
            .unwrap();
        assert!(result.status.success());
        let status = std::fs::read_to_string("/proc/thread-self/status").unwrap();
        assert_eq!(
            status
                .lines()
                .find_map(|s| s.strip_prefix("Cpus_allowed_list:"))
                .unwrap()
                .trim(),
            cpu
        );
    }
    let first = counters(active);
    move || {
        let last = counters(active);
        std::array::from_fn(|i| last[i] - first[i])
    }
}

fn setup() -> (Server, Reader, Reader) {
    let mut cfg = ServerConfig::default();
    cfg.gateway.publisher.queue_capacity = 8;
    cfg.gateway.publisher.backpressure_policy = BackpressurePolicy::RejectPublication;
    let mut s = Server::new(cfg, feed()).unwrap();
    s.register_instrument(instrument()).unwrap();
    s.start_empty(timestamp(0)).unwrap();
    let a = Reader::new(activate(&mut s, session(), 1));
    let b = Reader::new(activate(&mut s, SessionId::new(2), 4));
    (s, a, b)
}

fn trial(mode: &str, n: u64, active: bool) {
    let cap = match mode {
        "cap4" => 4,
        "cap64" => 64,
        _ => 16,
    };
    let block = matches!(mode, "block" | "relay-block");
    let trace = mode != "plain";
    let relay = matches!(mode, "relay" | "relay-block");
    let (mut s, mut a, mut b) = setup();
    let (fa, fb) = (a.first, b.first);
    // Match the size and variant of the real frame without running a book in the relay loop.
    let mut sample = {
        let (mut v, mut r, _) = setup();
        assert_eq!(
            v.ingest_event(event(1), timestamp(11)).unwrap(),
            RecoveryOutcome::Published { sequence: 1 }
        );
        assert!(!r.service(&mut v, timestamp(11)));
        r.q.pop_front().unwrap()
    };
    let mut ingress = Histogram::new(trace);
    let mut cost = Histogram::new(trace && !relay);
    let fixed = Instant::now();
    let mut starts = [(0, fixed); 32];
    let (ready, wait) = sync_channel(3);
    let ready = &ready;
    std::thread::scope(|scope| {
        let (tx, rx) = sync_channel::<(EventEnvelope, Instant)>(cap);
        let (ta, xa) = sync_channel(cap);
        let (tb, xb) = sync_channel(cap);
        let (go, signal) = sync_channel::<()>(1);
        let reader = move |role, rx: Receiver<Packet>, first: u64| {
            let mut h = Histogram::new(trace);
            let mut q = Burst::default();
            let stop = meter(active, mode, role);
            ready.send(()).unwrap();
            for i in 1..=n {
                let (frame, start) = q.get(&rx, block || mode == "readers", mode == "burst");
                if trace {
                    h.add(start.elapsed().as_nanos().try_into().unwrap());
                }
                assert_eq!(frame.transport_sequence, first + i - 1);
                let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = frame.message
                else {
                    panic!("frame")
                };
                assert_eq!(p.sequence, i);
                assert_eq!(p.payload, event(i));
            }
            let end = Instant::now();
            let stats = stop();
            assert!(rx.recv().is_err());
            (end, stats, h, q.hits)
        };
        let left = scope.spawn(move || reader(2, xa, fa));
        let right = scope.spawn(move || reader(3, xb, fb));
        let producer = scope.spawn(move || {
            let stop = meter(active, mode, 0);
            ready.send(()).unwrap();
            signal.recv_timeout(WAIT).unwrap();
            for i in 1..=n {
                tx.send((event(i), if trace { Instant::now() } else { fixed }))
                    .unwrap();
            }
            stop()
        });
        for _ in 0..3 {
            wait.recv_timeout(WAIT).unwrap();
        }
        let mut q = Burst::default();
        let stop = meter(active, mode, 1);
        let begin = Instant::now();
        go.send(()).unwrap();
        for i in 1..=n {
            let (msg, start) = q.get(&rx, block || mode == "input", mode == "burst");
            if trace {
                ingress.add(start.elapsed().as_nanos().try_into().unwrap());
            }
            if relay {
                let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = &mut sample.message
                else {
                    panic!("template")
                };
                p.sequence = i;
                p.payload = msg;
                sample.transport_sequence = fa + i - 1;
                ta.send((sample, start)).unwrap();
                sample.transport_sequence = fb + i - 1;
                tb.send((sample, start)).unwrap();
                continue;
            }
            starts[i as usize % 32] = (i, start);
            let t = timestamp(i + 10);
            let now = if trace { Instant::now() } else { fixed };
            let outcome = s.ingest_event(msg, t).unwrap();
            if trace {
                cost.add(now.elapsed().as_nanos().try_into().unwrap());
            }
            assert_eq!(outcome, RecoveryOutcome::Published { sequence: i });
            assert!(!a.service(&mut s, t));
            assert!(drain(&mut a, &ta, &starts, true));
            assert!(!b.service(&mut s, t));
            assert!(drain(&mut b, &tb, &starts, true));
        }
        let owner = stop();
        drop((ta, tb));
        let source = producer.join().unwrap();
        assert!(rx.recv().is_err());
        let (ea, sa, ha, ba) = left.join().unwrap();
        let (eb, sb, hb, bb) = right.join().unwrap();
        if !relay {
            assert_eq!((a.seen, b.seen), (n, n));
            let p = s.pipeline().gateway().publisher_stats();
            assert_eq!(
                (
                    p.publications_accepted,
                    p.publications_rejected,
                    p.sink_failures
                ),
                (n, 0, 0)
            );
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
            assert_eq!(s.status().publication_watermark, n);
            assert_eq!(s.status().next_expected, SequenceNumber::new(n + 1));
            assert!(s.is_publishable());
            check_book(&s, n);
        }
        if active {
            let wall = ea.max(eb).duration_since(begin).as_nanos();
            let stats = [source, owner, sa, sb];
            let hits = [q.hits, ba, bb];
            let times = [ingress, cost, ha, hb].map(|h| {
                if h.bins.is_empty() {
                    vec![]
                } else {
                    h.ranks(n).to_vec()
                }
            });
            println!("\nHANDOFF [\"{mode}\",{n},{wall},{stats:?},{hits:?},{times:?}]");
        }
    });
}

#[test]
fn matrix() {
    if let Ok(mode) = std::env::var("MAXWELL_HANDOFF") {
        assert!(MODES.contains(&mode.as_str()));
        trial(&mode, 4160, false);
        trial(&mode, 131_136, true);
    } else {
        for mode in MODES {
            trial(mode, 257, false);
        }
    }
}

#[path = "batches.rs"]
mod batches;
