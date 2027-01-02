use super::*;

const CASES: [&str; 13] = [
    "one", "two", "four", "eight", "sixteen", "in8", "out8", "i4", "i64", "a4", "a64", "b4", "b64",
];

struct Group<T, const W: usize> {
    items: [Option<T>; W],
    sealed: Instant,
}

type Delivery = (DownstreamFrame, Instant, Instant);

fn put<T, const W: usize>(
    tx: &impl ring::SendGroup<Group<T, W>>,
    slots: &mut [Option<T>; W],
    value: T,
    i: u64,
    n: u64,
) -> u64 {
    let k = (i - 1) as usize % W;
    assert!(slots[k].replace(value).is_none());
    if k + 1 < W && i < n {
        return 0;
    }
    let items = std::mem::replace(slots, [const { None }; W]);
    assert!(
        tx.send(Group {
            items,
            sealed: Instant::now()
        })
        .is_ok()
    );
    1
}

fn take<T, const W: usize>(
    rx: &Receiver<Group<T, W>>,
    n: u64,
    mut visit: impl FnMut(u64, T, Instant, Instant),
) {
    let mut i = 0;
    while i < n {
        let group = rx.recv_timeout(WAIT).unwrap();
        let arrived = Instant::now();
        for slot in group.items {
            if i == n {
                assert!(slot.is_none());
            } else {
                i += 1;
                visit(i, slot.unwrap(), group.sealed, arrived);
            }
        }
    }
}

fn closed<T>(rx: Receiver<T>) {
    assert!(matches!(
        rx.recv_timeout(WAIT),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected)
    ));
}

fn record(h: &mut Histogram, start: Instant, end: Instant) {
    h.add(
        end.checked_duration_since(start)
            .unwrap()
            .as_nanos()
            .try_into()
            .unwrap(),
    );
}

fn measure<const I: usize, const O: usize>(mode: &str, caps: [usize; 3], n: u64, report: bool) {
    let (mut s, mut a, mut b) = setup();
    let (fa, fb) = (a.first, b.first);
    let [ci, ca, cb] = caps;
    assert!(ci.is_multiple_of(I) && ca.is_multiple_of(O) && cb.is_multiple_of(O));
    let (ready, wait) = sync_channel(3);
    let ready = &ready;
    let mut fill = Histogram::new(true);
    let mut ingress = Histogram::new(true);
    let mut ingest = Histogram::new(true);
    std::thread::scope(|scope| {
        let (tx, rx) = sync_channel::<Group<(EventEnvelope, Instant), I>>(ci / I);
        let (ta, xa) = sync_channel(ca / O);
        let (tb, xb) = sync_channel(cb / O);
        let (go, signal) = sync_channel::<()>(1);
        let read = move |role, rx: Receiver<Group<Delivery, O>>, first: u64| {
            let mut received = Histogram::new(true);
            let mut held = Histogram::new(true);
            let mut checked = Histogram::new(true);
            let stop = meter(report, mode, role);
            ready.send(()).unwrap();
            take(&rx, n, |i, (frame, start, queued), sealed, arrived| {
                record(&mut received, start, arrived);
                record(&mut held, queued, sealed);
                assert_eq!(frame.transport_sequence, first + i - 1);
                let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = frame.message
                else {
                    panic!("frame")
                };
                assert_eq!(p.sequence, i);
                assert_eq!(p.payload, event(i));
                record(&mut checked, start, Instant::now());
            });
            let end = Instant::now();
            let stats = stop();
            closed(rx);
            (end, stats, received, held, checked)
        };
        let left = scope.spawn(move || read(2, xa, fa));
        let right = scope.spawn(move || read(3, xb, fb));
        let producer = scope.spawn(move || {
            let mut slots = [None; I];
            let mut sent = 0;
            let stop = meter(report, mode, 0);
            ready.send(()).unwrap();
            signal.recv_timeout(WAIT).unwrap();
            for i in 1..=n {
                sent += put(&tx, &mut slots, (event(i), Instant::now()), i, n);
            }
            drop(tx);
            (sent, stop())
        });
        let mut buf_a = [None; O];
        let mut buf_b = [None; O];
        let (mut na, mut nb) = (0, 0);
        for _ in 0..3 {
            wait.recv_timeout(WAIT).unwrap();
        }
        let stop = meter(report, mode, 1);
        let begin = Instant::now();
        go.send(()).unwrap();
        take(&rx, n, |i, (msg, start), sealed, arrived| {
            record(&mut fill, start, sealed);
            record(&mut ingress, start, arrived);
            let t = timestamp(i + 10);
            let now = Instant::now();
            let outcome = s.ingest_event(msg, t).unwrap();
            record(&mut ingest, now, Instant::now());
            assert_eq!(outcome, RecoveryOutcome::Published { sequence: i });
            let mut send = |r: &mut Reader,
                            tx: &SyncSender<Group<Delivery, O>>,
                            buf: &mut [Option<Delivery>; O]| {
                assert!(!r.service(&mut s, t));
                assert_eq!(r.q.len(), 1);
                let frame = r.q.pop_front().unwrap();
                put(tx, buf, (frame, start, Instant::now()), i, n)
            };
            na += send(&mut a, &ta, &mut buf_a);
            nb += send(&mut b, &tb, &mut buf_b);
        });
        drop((ta, tb));
        let owner = stop();
        let (ni, source) = producer.join().unwrap();
        closed(rx);
        let (ea, sa, ha, wa, va) = left.join().unwrap();
        let (eb, sb, hb, wb, vb) = right.join().unwrap();
        let counts = [ni, na, nb];
        assert_eq!(counts, [I, O, O].map(|w| n.div_ceil(w as u64)));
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
        if report {
            let wall = ea.max(eb).duration_since(begin).as_nanos();
            let stats = [source, owner, sa, sb];
            let times = [fill, ingress, ingest, ha, hb, wa, wb, va, vb].map(|h| {
                assert_eq!(h.bins.iter().sum::<u64>(), n);
                h.ranks(n)
            });
            println!(
                "\nBATCHED [\"{mode}\",{n},{wall},[{I},{O}],{caps:?},{counts:?},{stats:?},{times:?}]"
            );
        }
    });
}

fn scenario(mode: &str, n: u64, report: bool) {
    let mut caps = [16; 3];
    match mode {
        "two" => measure::<2, 2>(mode, caps, n, report),
        "four" => measure::<4, 4>(mode, caps, n, report),
        "eight" => measure::<8, 8>(mode, caps, n, report),
        "sixteen" => measure::<16, 16>(mode, caps, n, report),
        "in8" => measure::<8, 1>(mode, caps, n, report),
        "out8" => measure::<1, 8>(mode, caps, n, report),
        _ => {
            if mode != "one" {
                let lane = match &mode[..1] {
                    "i" => 0,
                    "a" => 1,
                    "b" => 2,
                    _ => panic!("lane"),
                };
                caps[lane] = mode[1..].parse().unwrap();
            }
            measure::<1, 1>(mode, caps, n, report);
        }
    }
}

#[test]
fn tails() {
    for n in [1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 127, 128, 129] {
        for mode in ["in8", "out8", "sixteen"] {
            scenario(mode, n, false);
        }
    }
}

#[test]
fn sweep() {
    if let Ok(mode) = std::env::var("MAXWELL_BATCH") {
        assert!(CASES.contains(&mode.as_str()));
        scenario(&mode, 4160, false);
        scenario(&mode, 131_136, true);
    } else {
        for mode in CASES {
            scenario(mode, 257, false);
        }
    }
}

#[path = "dispatch.rs"]
mod dispatch;

#[path = "ring.rs"]
mod ring;
