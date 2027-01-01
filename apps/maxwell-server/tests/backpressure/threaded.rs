use super::*;
use maxwell_server::downstream::DownstreamFrame;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(30);
type Packet = (DownstreamFrame, Instant);
type Starts = [(u64, Instant); 32];

fn consume(rx: Receiver<Packet>, first: u64, n: u64, before: impl Fn(u64)) -> [u64; 5] {
    let mut h = Histogram::new(true);
    for i in 1..=n {
        if (i - 1).is_multiple_of(40) {
            before(i);
        }
        let (frame, start) = rx.recv_timeout(WAIT).unwrap();
        h.add(start.elapsed().as_nanos().try_into().unwrap());
        assert_eq!(frame.transport_sequence, first + (i - 1));
        let DownstreamMessage::Gateway(ServerMessage::Incremental(p)) = frame.message else {
            panic!("expected incremental")
        };
        assert_eq!(p.sequence, i);
        assert_eq!(p.payload, event(i));
    }
    assert!(rx.recv().is_err());
    h.ranks(n)
}

// Keep the head in the connection until the channel accepts its copy.
fn drain(r: &mut Reader, tx: &SyncSender<Packet>, starts: &Starts, wait: bool) -> bool {
    while let Some(&frame) = r.q.front() {
        let next = r.seen + 1;
        let (id, start) = starts[next as usize % 32];
        assert_eq!(id, next);
        let packet = (frame, start);
        if wait {
            tx.send(packet).unwrap();
        } else {
            match tx.try_send(packet) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => return false,
                Err(TrySendError::Disconnected(_)) => panic!("reader stopped"),
            }
        }
        assert_eq!(r.q.pop_front(), Some(frame));
        r.seen = next;
    }
    true
}

fn resume(
    s: &mut Server,
    b: &mut Reader,
    t: MonotonicTimestamp,
    tx: &SyncSender<Packet>,
    starts: &Starts,
    gate: &SyncSender<()>,
) {
    gate.send(()).unwrap();
    assert!(drain(b, tx, starts, true));
    assert!(!b.service(s, t));
    assert!(drain(b, tx, starts, true));
}

fn run(n: u64, stall: bool, report: bool) {
    let mut cfg = ServerConfig::default();
    cfg.gateway.publisher.queue_capacity = 8;
    cfg.gateway.publisher.backpressure_policy = BackpressurePolicy::RejectPublication;
    let mut s = Server::new(cfg, feed()).unwrap();
    s.register_instrument(instrument()).unwrap();
    s.start_empty(timestamp(0)).unwrap();
    let mut a = Reader::new(activate(&mut s, session(), 1));
    let mut b = Reader::new(activate(&mut s, SessionId::new(2), 4));
    let (fa, fb) = (a.first, b.first);
    let mut ingress = Histogram::new(true);
    let mut ingest = Histogram::new(true);
    let (mut retries, mut blocked) = (0_u64, 0_u64);
    let (elapsed, ra, rb) = std::thread::scope(|scope| {
        let (input, rx) = sync_channel::<(EventEnvelope, Instant)>(16);
        let (ta, xa) = sync_channel(16);
        let (tb, xb) = sync_channel(16);
        let (gate, permit) = sync_channel(1);
        let (ack, progress) = sync_channel(1);
        let fast = scope.spawn(move || {
            consume(xa, fa, n, |i| {
                if stall && i > 1 {
                    ack.send(i - 1).unwrap();
                }
            })
        });
        let slow = scope.spawn(move || {
            consume(xb, fb, n, |_| {
                if stall {
                    permit.recv_timeout(WAIT).unwrap();
                }
            })
        });
        let begin = Instant::now();
        let mut starts = [(0, begin); 32];
        let producer = scope.spawn(move || {
            for i in 1..=n {
                input.send((event(i), Instant::now())).unwrap();
            }
        });
        for i in 1..=n {
            let (msg, start) = rx.recv_timeout(WAIT).unwrap();
            ingress.add(start.elapsed().as_nanos().try_into().unwrap());
            starts[i as usize % 32] = (i, start);
            let t = timestamp(i + 10);
            let k = (i - 1) % 40 + 1;
            let now = Instant::now();
            let outcome = s.ingest_event(msg, t).unwrap();
            ingest.add(now.elapsed().as_nanos().try_into().unwrap());
            if stall && k == 1 && i > 1 {
                assert_eq!(outcome, RecoveryOutcome::PublicationPending);
                assert_eq!(s.status().next_expected, SequenceNumber::new(i + 1));
                assert_eq!(s.status().publication_watermark, i - 1);
                assert!(!s.is_publishable());
                assert_eq!((a.seen, b.seen, b.q.len()), (i - 1, i - 25, 16));
                assert_eq!(progress.recv_timeout(WAIT).unwrap(), i - 1);
                resume(&mut s, &mut b, t, &tb, &starts, &gate);
                assert_eq!(b.seen, i - 1);
                assert_eq!(
                    s.retry_publication().unwrap(),
                    PublicationOutcome::Published { sequence: i }
                );
                retries += 1;
            } else {
                assert_eq!(outcome, RecoveryOutcome::Published { sequence: i });
            }
            assert!(!a.service(&mut s, t));
            assert!(drain(&mut a, &ta, &starts, true));
            let stopped = b.service(&mut s, t);
            assert_eq!(stopped, stall && k > 32);
            blocked += u64::from(stopped);
            let full = stall && k > 16;
            assert_eq!(drain(&mut b, &tb, &starts, !full), !full);
        }
        if stall {
            resume(&mut s, &mut b, timestamp(n + 11), &tb, &starts, &gate);
        }
        drop((ta, tb));
        producer.join().unwrap();
        assert!(rx.recv().is_err());
        let left = fast.join().unwrap();
        let right = slow.join().unwrap();
        (begin.elapsed().as_nanos(), left, right)
    });
    assert_eq!((a.seen, b.seen), (n, n));
    assert_eq!(retries, if stall { (n - 1) / 40 } else { 0 });
    assert_eq!(
        blocked,
        if stall {
            n / 40 * 8 + (n % 40).saturating_sub(32)
        } else {
            0
        }
    );
    assert!(s.is_publishable());
    assert_eq!(s.status().publication_watermark, n);
    assert_eq!(s.status().next_expected, SequenceNumber::new(n + 1));
    let p = s.pipeline().gateway().publisher_stats();
    assert_eq!(
        (
            p.publications_accepted,
            p.publications_rejected,
            p.sink_failures
        ),
        (n, retries, blocked)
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
    check_book(&s, n);
    if report {
        let queue = ingress.ranks(n);
        let cost = ingest.ranks(n);
        println!(
            "\nTHREADED [{stall},{n},{retries},{blocked},{elapsed},{queue:?},{cost:?},{ra:?},{rb:?}]"
        );
    }
}

#[test]
fn edges() {
    for n in [1, 16, 17, 32, 33, 40, 41, 64, 80, 81, 128, 129, 4160] {
        for stall in [false, true] {
            run(n, stall, false);
        }
    }
}

#[test]
fn trials() {
    let report = std::env::var_os("MAXWELL_THREADS").is_some();
    let n = if report { 524_352 } else { 1_345 };
    for stall in [false, true, true, false, false, true] {
        run(n, stall, report);
    }
}

#[path = "handoff.rs"]
mod handoff;
