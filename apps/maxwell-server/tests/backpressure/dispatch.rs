use super::ring::SendGroup;
use super::*;
use std::sync::mpsc::{RecvTimeoutError, TryRecvError};
use std::time::Duration;

type Input = (EventEnvelope, Instant);

fn collect<const W: usize>(
    rx: &Receiver<Input>,
    carry: &mut Option<Input>,
    age: Duration,
) -> Group<Input, W> {
    let first = carry
        .take()
        .unwrap_or_else(|| rx.recv_timeout(WAIT).unwrap());
    let due = first.1 + age;
    let mut items = [None; W];
    items[0] = Some(first);
    for slot in &mut items[1..] {
        let now = Instant::now();
        if now >= due {
            break;
        }
        match rx.recv_timeout(due - now) {
            Ok(item) if item.1 >= due => {
                *carry = Some(item);
                break;
            }
            Ok(item) => *slot = Some(item),
            Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
        }
    }
    Group {
        items,
        sealed: Instant::now(),
    }
}

fn receive<T>(rx: &ring::Rx<T>, polls: usize, hits: &mut u64) -> T {
    for _ in 0..polls {
        match rx.try_recv() {
            Ok(value) => {
                *hits += 1;
                return value;
            }
            Err(TryRecvError::Empty) => std::hint::spin_loop(),
            Err(TryRecvError::Disconnected) => panic!("early disconnect"),
        }
    }
    rx.recv_timeout(WAIT).unwrap()
}

fn trial<const W: usize>(order: &str, polls: usize, n: u64, quiet: bool, report: bool) {
    routed::<W>(order, polls, n, quiet, report, "std");
}

fn routed<const W: usize>(
    order: &str,
    polls: usize,
    n: u64,
    quiet: bool,
    report: bool,
    mode: &str,
) {
    let (input, output) = match mode {
        "std" => (false, false),
        "input" => (true, false),
        "readers" => (false, true),
        "all" => (true, true),
        _ => panic!("transport"),
    };
    let (mut s, mut a, mut b) = setup();
    let (fa, fb) = (a.first, b.first);
    let (ready, wait) = sync_channel(3);
    let (ack, acks) = sync_channel(2);
    let (ready, ack) = (&ready, &ack);
    let capacity = 16 / W;
    let expected = if quiet { 2 } else { n.div_ceil(W as u64) };
    std::thread::scope(|scope| {
        let (tx, rx) = ring::pair::<Group<Input, W>>(capacity, input);
        let (ta, xa) = ring::pair(capacity, output);
        let (tb, xb) = ring::pair(capacity, output);
        if report {
            println!(
                "\nRING_SLOTS {:?}",
                [tx.ring_slots(), ta.ring_slots(), tb.ring_slots()]
            );
        }
        let (go, signal) = sync_channel::<()>(1);
        let read = move |role, rx: ring::Rx<Group<Delivery, W>>, first: u64| {
            let mut hold = Histogram::new(true);
            let mut done = Histogram::new(true);
            let (mut seen, mut hits) = (0_u64, 0_u64);
            let stop = meter(report, order, role);
            ready.send(()).unwrap();
            for _ in 0..expected {
                let g = receive(&rx, polls, &mut hits);
                for item in g.items.into_iter().flatten() {
                    let (frame, start, queued) = item;
                    record(&mut hold, queued, g.sealed);
                    assert_eq!(frame.transport_sequence, first + seen);
                    seen += 1;
                    let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = frame.message
                    else {
                        panic!("frame")
                    };
                    assert_eq!(p.sequence, seen);
                    assert_eq!(p.payload, event(seen));
                    record(&mut done, start, Instant::now());
                    if quiet && seen == 1 {
                        ack.send(role).unwrap();
                    }
                }
            }
            let end = Instant::now();
            let stats = stop();
            assert_eq!(seen, n);
            rx.expect_closed(WAIT);
            (end, stats, hold, done, hits)
        };
        let left = scope.spawn(move || read(2, xa, fa));
        let right = scope.spawn(move || read(3, xb, fb));
        let producer = scope.spawn(move || {
            let stop = meter(report, order, 0);
            ready.send(()).unwrap();
            signal.recv_timeout(WAIT).unwrap();
            if quiet {
                let (feed, stream) = sync_channel(1);
                let age = Duration::from_millis(2);
                let start = Instant::now();
                feed.send((event(1), start)).unwrap();
                let mut carry = None;
                let group = collect::<W>(&stream, &mut carry, age);
                assert!(group.sealed >= start + age);
                assert!(tx.send(group).is_ok());
                let mut roles = [
                    acks.recv_timeout(WAIT).unwrap(),
                    acks.recv_timeout(WAIT).unwrap(),
                ];
                roles.sort_unstable();
                assert_eq!(roles, [2, 3]);
                feed.send((event(2), Instant::now())).unwrap();
                drop(feed);
                assert!(tx.send(collect(&stream, &mut carry, age)).is_ok());
            } else {
                let mut buf = [None; W];
                let mut sent = 0;
                for i in 1..=n {
                    sent += put(&tx, &mut buf, (event(i), Instant::now()), i, n);
                }
                assert_eq!(sent, expected);
            }
            drop(tx);
            stop()
        });
        let mut send_a = Histogram::new(true);
        let mut send_b = Histogram::new(true);
        let mut first_a = 0_u64;
        let mut i = 0_u64;
        for _ in 0..3 {
            wait.recv_timeout(WAIT).unwrap();
        }
        let stop = meter(report, order, 1);
        let begin = Instant::now();
        go.send(()).unwrap();
        for k in 0..expected {
            let group = rx.recv_timeout(WAIT).unwrap();
            let len = if quiet { 1 } else { (n - i).min(W as u64) };
            let reverse = order == "ba" || (order == "alt" && !k.is_multiple_of(2));
            first_a += u64::from(!reverse);
            let mut aa = [None; W];
            let mut bb = [None; W];
            for (j, item) in (1_u64..).zip(group.items) {
                if j > len {
                    assert!(item.is_none());
                    continue;
                }
                let (msg, start) = item.unwrap();
                i += 1;
                let t = timestamp(i + 10);
                assert_eq!(
                    s.ingest_event(msg, t).unwrap(),
                    RecoveryOutcome::Published { sequence: i }
                );
                let mut send = |r: &mut Reader,
                                out: &ring::Tx<Group<Delivery, W>>,
                                buf: &mut [Option<Delivery>; W],
                                h: &mut Histogram| {
                    assert!(!r.service(&mut s, t));
                    assert_eq!(r.q.len(), 1);
                    let frame = r.q.pop_front().unwrap();
                    let now = Instant::now();
                    let count = put(out, buf, (frame, start, now), j, len);
                    assert_eq!(count, u64::from(j == len));
                    if count == 1 {
                        record(h, now, Instant::now());
                    }
                };
                if reverse {
                    send(&mut b, &tb, &mut bb, &mut send_b);
                    send(&mut a, &ta, &mut aa, &mut send_a);
                } else {
                    send(&mut a, &ta, &mut aa, &mut send_a);
                    send(&mut b, &tb, &mut bb, &mut send_b);
                }
            }
        }
        drop((ta, tb));
        let owner = stop();
        let source = producer.join().unwrap();
        rx.expect_closed(WAIT);
        let (ea, sa, ha, da, pa) = left.join().unwrap();
        let (eb, sb, hb, db, pb) = right.join().unwrap();
        assert_eq!(i, n);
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
            let hits = [pa, pb];
            let ranks = |h: Histogram, m| {
                assert_eq!(h.bins.iter().sum::<u64>(), m);
                h.ranks(m)
            };
            let times = [
                ranks(ha, n),
                ranks(hb, n),
                ranks(da, n),
                ranks(db, n),
                ranks(send_a, expected),
                ranks(send_b, expected),
            ];
            println!(
                "\nDISPATCH [\"{order}\",{W},{polls},{n},{wall},{expected},{first_a},{hits:?},{stats:?},{times:?}]"
            );
        }
    });
}

#[test]
fn poll_paths() {
    let (tx, rx) = ring::pair(2, false);
    tx.send(1).unwrap();
    tx.send(2).unwrap();
    let mut hits = 0;
    assert_eq!(receive(&rx, 0, &mut hits), 1);
    assert_eq!(hits, 0);
    assert_eq!(receive(&rx, 32, &mut hits), 2);
    assert_eq!(hits, 1);
}

#[test]
fn idle_flush() {
    trial::<8>("ab", 0, 2, true, false);
    trial::<16>("ba", 32, 2, true, false);
}

#[test]
fn partial() {
    for order in ["ab", "ba", "alt"] {
        for n in [1, 7, 8, 9, 15, 16, 17, 31, 32, 33, 129] {
            trial::<8>(order, 32, n, false, false);
            trial::<16>(order, 0, n, false, false);
        }
    }
}

#[test]
fn sweep() {
    let Ok(case) = std::env::var("MAXWELL_DISPATCH") else {
        trial::<16>("alt", 256, 4160, false, false);
        return;
    };
    let parts: Vec<_> = case.split('/').collect();
    let [order, width, count] = parts[..] else {
        panic!("case")
    };
    assert!(matches!(order, "ab" | "ba" | "alt"));
    let polls = count.parse::<usize>().unwrap();
    assert!(matches!(polls, 0 | 32 | 256));
    for (n, report) in [(4160, false), (131_136, true)] {
        match width {
            "8" => trial::<8>(order, polls, n, false, report),
            "16" => trial::<16>(order, polls, n, false, report),
            _ => panic!("width"),
        }
    }
}

#[test]
fn transports() {
    let Ok(case) = std::env::var("MAXWELL_RING") else {
        for mode in ["input", "readers", "all"] {
            routed::<16>("ab", 0, 2, true, false, mode);
            for n in [1, 15, 16, 17, 33, 129] {
                routed::<8>("alt", 0, n, false, false, mode);
                routed::<16>("ab", 0, n, false, false, mode);
            }
        }
        return;
    };
    let parts: Vec<_> = case.split('/').collect();
    let [mode, order, width] = parts[..] else {
        panic!("case")
    };
    assert!(matches!(order, "ab" | "alt"));
    for (n, report) in [(4160, false), (131_136, true)] {
        match width {
            "8" => routed::<8>(order, 0, n, false, report, mode),
            "16" => routed::<16>(order, 0, n, false, report, mode),
            _ => panic!("width"),
        }
    }
}
