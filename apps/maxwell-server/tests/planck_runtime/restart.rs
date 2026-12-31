//! Drive the real owner and sockets with explicit TCP barriers.
use super::*;
use maxwell_planck::planck_wire::{
    ReplayBegin, ReplayRequest, SnapshotBegin, SnapshotEnd, SnapshotRequest, VenueId,
};
use maxwell_server::tcp_recovery_config::TcpRecoveryConfig;
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    time::Instant,
};

const WAIT: Duration = Duration::from_secs(8);
fn id(generation: u64) -> VenueId {
    VenueId { generation, ..ID }
}

fn setup(session: u64) -> (Runtime, Venue, TcpListener) {
    let tcp = TcpListener::bind(loopback()).unwrap();
    tcp.set_nonblocking(true).unwrap();
    let mut v = Venue::new();
    let mut cfg = config(&v);
    cfg.feed.session_id = SessionId::new(session);
    cfg.idle_timeout = None;
    cfg.poll_interval = Duration::from_millis(2);
    let mut opts = TcpRecoveryConfig::new(tcp.local_addr().unwrap());
    opts.request_timeout = WAIT;
    opts.max_buffered_events = 8;
    cfg.tcp_recovery = Some(opts);
    let mut r = Runtime::bind(cfg, server_config(128), &market().instruments().unwrap()).unwrap();
    v.server = r.local_addr().unwrap();
    v.publish(1, &[bid(71), bid(72), bid(73)]);
    r.step().unwrap();
    assert_eq!(order_count(&r), 3);
    (r, v, tcp)
}
fn data(v: &mut Venue, g: u64, seq: u64, order: u64) {
    let mut d = datagram(STREAM, seq, &[bid(order)]);
    let mut h = PacketHeader::decode(&d).unwrap();
    h.venue = id(g);
    h.epoch = g + 1;
    d[..PacketHeader::SIZE].copy_from_slice(&h.to_bytes());
    v.publish_raw(&d);
}
fn request(r: &mut Runtime, tcp: &TcpListener, bytes: &[u8]) -> TcpStream {
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < WAIT);
        r.step().unwrap();
        assert!(!r.server().is_publishable());
        match tcp.accept() {
            Ok((mut s, _)) => {
                s.set_read_timeout(Some(WAIT)).unwrap();
                s.set_write_timeout(Some(WAIT)).unwrap();
                let mut buf = vec![0; bytes.len()];
                s.read_exact(&mut buf).unwrap();
                assert_eq!(buf, bytes);
                return s;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
    }
}
fn snapshot(r: &mut Runtime, tcp: &TcpListener) -> TcpStream {
    request(r, tcp, &SnapshotRequest::new(STREAM).to_bytes())
}
fn reply(mut s: TcpStream, g: u64, epoch: u64, last: u64) {
    let mut out = SnapshotBegin {
        stream_id: STREAM,
        venue: id(g),
        epoch,
        last_sequence: last,
        orders: u32::from(last > 0),
    }
    .to_bytes()
    .to_vec();
    if last > 0 {
        out.extend(bid(10));
    }
    out.extend(
        SnapshotEnd {
            stream_id: STREAM,
            last_sequence: last,
        }
        .to_bytes(),
    );
    s.write_all(&out).unwrap();
}
fn replay(mut s: TcpStream, g: u64) {
    let mut out = ReplayBegin {
        stream_id: STREAM,
        venue: id(g),
        epoch: g + 1,
        first_sequence: 2,
        count: 1,
    }
    .to_bytes()
    .to_vec();
    out.extend(bid(20));
    s.write_all(&out).unwrap();
}
fn finish(r: &mut Runtime) -> ServerResult<()> {
    let start = Instant::now();
    while !r.server().is_publishable() {
        assert!(start.elapsed() < WAIT);
        r.step()?;
    }
    Ok(())
}
fn stale(r: &Runtime, session: u64) {
    let f = FeedId::new(feed().stream_id, SessionId::new(session));
    assert!(!r.server().is_synchronized());
    assert_eq!(r.server().upstream().feed(), f);
    assert_eq!(r.server().recovery().feed(), f);
    assert_eq!(r.server().status().next_expected, SequenceNumber::ONE);
    for b in r.server().pipeline().books().iter() {
        assert_eq!(b.feed(), f);
        assert_eq!(b.state(), maxwell_book::BookState::RecoveryRequired);
        assert!(b.is_empty());
    }
}
#[test]
fn restart_empty_after_gap() {
    let (mut r, mut v, tcp) = setup(41);
    v.publish(9, &[bid(79)]);
    r.step().unwrap();
    assert_eq!(r.server().recovery().manager().buffered_events(), 1);
    v.publish_raw(&beat(id(4), 5, 1));
    let s = snapshot(&mut r, &tcp);
    stale(&r, 42);
    assert_eq!(r.server().recovery().manager().buffered_events(), 0);
    v.heartbeat(99);
    v.publish_raw(&beat(id(4), 6, 77));
    v.publish_raw(&beat(
        VenueId {
            history_low: 9,
            ..id(5)
        },
        6,
        88,
    ));
    r.step().unwrap();
    assert_eq!(r.stats().rejected, 3);
    reply(s, 4, 5, 0);
    finish(&mut r).unwrap();
    assert_eq!(r.server().status().next_expected, SequenceNumber::ONE);
    data(&mut v, 4, 1, 80);
    r.step().unwrap();
    assert_eq!(remaining(&r, 80), Some(10));
    assert_eq!(order_count(&r), 1);
    assert_eq!(r.stats().generation_changes, 1);
}
#[test]
fn restart_trigger_and_partial_replay() {
    let (mut r, mut v, tcp) = setup(1);
    let published = r.server().status().publication_watermark;
    data(&mut v, 4, 3, 30);
    let s = snapshot(&mut r, &tcp);
    stale(&r, 2);
    data(&mut v, 4, 4, 40);
    data(&mut v, 4, 3, 30);
    r.step().unwrap();
    reply(s, 4, 5, 1);
    let s = request(&mut r, &tcp, &ReplayRequest::new(STREAM, 2, 3).to_bytes());
    replay(s, 4);
    finish(&mut r).unwrap();
    assert_eq!(r.server().status().next_expected.raw(), 5);
    assert_eq!(r.server().status().publication_watermark, published);
    for order in [10, 20, 30, 40] {
        assert_eq!(remaining(&r, order), Some(10));
    }
    assert_eq!(order_count(&r), 4);
    assert_eq!(r.stats().retransmit_requests, 0);
    assert_eq!(r.stats().resynchronizations, 1);
}
#[test]
fn restart_during_worker() {
    let (mut r, mut v, tcp) = setup(1);
    data(&mut v, 4, 7, 70);
    let old = snapshot(&mut r, &tcp);
    data(&mut v, 5, 1, 50);
    r.step().unwrap();
    stale(&r, 3);
    reply(old, 4, 5, 7);
    let fresh = snapshot(&mut r, &tcp);
    reply(fresh, 5, 6, 0);
    finish(&mut r).unwrap();
    assert_eq!(order_count(&r), 1);
    assert_eq!(remaining(&r, 50), Some(10));
    assert_eq!(r.stats().generation_changes, 2);
    assert_eq!(r.stats().resynchronizations, 1);
}
#[test]
fn restart_tcp_first() {
    for during_replay in [false, true] {
        let (mut r, mut v, tcp) = setup(1);
        v.publish_raw(&beat(id(4), 5, 3));
        let s = snapshot(&mut r, &tcp);
        if during_replay {
            reply(s, 4, 5, 1);
            replay(
                request(&mut r, &tcp, &ReplayRequest::new(STREAM, 2, 1).to_bytes()),
                5,
            );
        } else {
            reply(s, 5, 6, 12);
        }
        let fresh = snapshot(&mut r, &tcp);
        stale(&r, 3);
        reply(fresh, 5, 6, 0);
        finish(&mut r).unwrap();
        assert_eq!(order_count(&r), 0);
        assert_eq!(r.stats().generation_changes, 2);
    }
}
#[test]
fn restart_bad_snapshot() {
    for (g, e) in [(3, 4), (4, 6)] {
        let (mut r, mut v, tcp) = setup(1);
        v.publish_raw(&beat(id(4), 5, 1));
        reply(snapshot(&mut r, &tcp), g, e, 1);
        assert!(finish(&mut r).is_err());
        assert_eq!(r.server().state(), ServerState::Failed);
        assert!(!r.server().is_publishable());
    }
}
#[test]
fn restart_session_overflow() {
    let (mut r, mut v, _tcp) = setup(u64::MAX);
    v.publish_raw(&beat(id(4), 5, 1));
    assert!(r.step().is_err());
    assert_eq!(r.server().state(), ServerState::Failed);
    assert!(!r.server().is_synchronized());
}

use maxwell_server::runtime::{FloorMode, RunOptions};
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

struct Lab {
    base: PathBuf,
    tcp: TcpListener,
    v: Venue,
    opts: RunOptions,
}
impl Drop for Lab {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}
impl Lab {
    fn new() -> Self {
        static COUNT: AtomicU64 = AtomicU64::new(0);
        let base = std::env::temp_dir().join(format!(
            "mw-floor-{}-{}",
            std::process::id(),
            COUNT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&base).unwrap();
        let tcp = TcpListener::bind(loopback()).unwrap();
        tcp.set_nonblocking(true).unwrap();
        let v = Venue::new();
        let mut runtime = config(&v);
        runtime.poll_interval = Duration::from_millis(2);
        runtime.idle_timeout = None;
        let mut opts = TcpRecoveryConfig::new(tcp.local_addr().unwrap());
        opts.request_timeout = WAIT;
        runtime.tcp_recovery = Some(opts);
        let opts = RunOptions {
            runtime,
            market: Default::default(),
            planck_market: market(),
            request_batch: 128,
        };
        Self { base, tcp, v, opts }
    }
    fn dir(&self) -> PathBuf {
        self.base.join("state")
    }
    fn file(&self) -> PathBuf {
        self.dir().join("floor")
    }
    fn bind(&mut self, new: bool) -> ServerResult<Runtime> {
        let mode = if new {
            FloorMode::Create(self.dir())
        } else {
            FloorMode::Resume(self.dir())
        };
        let r = self.opts.bind_with_floor(&mode)?;
        self.v.server = r.local_addr()?;
        assert!(!r.server().is_publishable());
        Ok(r)
    }
    fn start(&mut self, g: u64, e: u64) -> Runtime {
        let mut r = self.bind(true).unwrap();
        reply(snapshot(&mut r, &self.tcp), g, e, 1);
        finish(&mut r).unwrap();
        assert_eq!(remaining(&r, 10), Some(10));
        r
    }
}
#[test]
fn floor_same_start() {
    let mut l = Lab::new();
    drop(l.start(3, 4));
    let mut r = l.bind(false).unwrap();
    let saved = fs::read(l.file()).unwrap();
    assert_eq!(r.server().upstream().feed().session_id.raw(), 2);
    let s = snapshot(&mut r, &l.tcp);
    for beat in [
        beat(id(2), 3, 77),
        beat(ID, 9, 78),
        beat(
            VenueId {
                history_high: 7,
                ..id(7)
            },
            8,
            79,
        ),
        beat(VenueId::NONE, 0, 80),
    ] {
        l.v.publish_raw(&beat);
    }
    data(&mut l.v, 3, 2, 20);
    r.step().unwrap();
    assert_eq!(r.stats().rejected, 4);
    assert!(!r.server().is_publishable());
    reply(s, 3, 4, 1);
    finish(&mut r).unwrap();
    assert_eq!(order_count(&r), 2);
    assert_eq!(remaining(&r, 20), Some(10));
    assert_eq!(fs::read(l.file()).unwrap(), saved);
    assert_eq!(r.stats().resynchronizations, 1);
}
#[test]
fn floor_tcp_first() {
    let mut l = Lab::new();
    drop(l.start(3, 4));
    let mut r = l.bind(false).unwrap();
    reply(snapshot(&mut r, &l.tcp), 7, 8, 1);
    let fresh = snapshot(&mut r, &l.tcp);
    stale(&r, 3);
    let b = fs::read(l.file()).unwrap();
    assert_eq!(b[20..44], id(7).to_bytes());
    reply(fresh, 7, 8, 0);
    finish(&mut r).unwrap();
    drop(r);
    let mut r = l.bind(false).unwrap();
    reply(snapshot(&mut r, &l.tcp), 3, 4, 1);
    assert!(finish(&mut r).is_err());
    assert!(!r.server().is_publishable());
}
#[test]
fn floor_udp_first() {
    let mut l = Lab::new();
    let mut r = l.start(3, 4);
    data(&mut l.v, 8, 1, 50);
    let s = snapshot(&mut r, &l.tcp);
    stale(&r, 2);
    let b = fs::read(l.file()).unwrap();
    assert_eq!(b[20..44], id(8).to_bytes());
    assert_eq!(b[44..52], 9u64.to_le_bytes());
    reply(s, 8, 9, 0);
    finish(&mut r).unwrap();
    assert_eq!(remaining(&r, 50), Some(10));
    drop(r);
    let mut r = l.bind(false).unwrap();
    reply(snapshot(&mut r, &l.tcp), 8, 10, 0);
    assert!(finish(&mut r).is_err());
    assert!(!r.server().is_publishable());
}
#[test]
fn floor_late_epoch() {
    let mut l = Lab::new();
    let mut r = l.start(3, 0);
    l.v.heartbeat(2);
    r.step().unwrap();
    assert_eq!(fs::read(l.file()).unwrap()[44..52], 4u64.to_le_bytes());
    drop(r);
    let mut r = l.bind(false).unwrap();
    l.v.publish_raw(&beat(ID, 44, 90));
    let s = snapshot(&mut r, &l.tcp);
    assert_eq!(r.stats().rejected, 1);
    reply(s, 3, 4, 1);
    finish(&mut r).unwrap();
}
#[test]
fn floor_exclusive() {
    let mut l = Lab::new();
    assert!(l.bind(false).is_err());
    let r = l.start(3, 4);
    assert!(l.bind(true).is_err());
    assert!(l.bind(false).is_err());
    drop(r);
    l.opts.runtime.feed.stream_id = StreamId::new(2);
    assert!(l.bind(false).is_err());
    l.opts.runtime.feed = feed();
    l.opts.runtime.allow_unmanaged_planck = true;
    assert!(l.bind(false).is_err());
    l.opts.runtime.allow_unmanaged_planck = false;
    l.opts.runtime.tcp_recovery = None;
    assert!(l.bind(false).is_err());
}
#[test]
fn floor_damage() {
    let mut l = Lab::new();
    drop(l.start(3, 4));
    let bytes = fs::read(l.file()).unwrap();
    assert_eq!(bytes.len(), 56);
    for i in 0..56 {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        fs::write(l.file(), bad).unwrap();
        assert!(l.bind(false).is_err());
    }
    for n in [0, 1, 55, 57] {
        let mut bad = bytes.clone();
        bad.resize(n, 0);
        fs::write(l.file(), bad).unwrap();
        assert!(l.bind(false).is_err());
    }
    fs::remove_file(l.file()).unwrap();
    assert!(l.bind(false).is_err());
    assert!(l.bind(true).is_err());
}
#[test]
fn floor_write_failure() {
    for tcp in [false, true] {
        let mut l = Lab::new();
        let mut r = if tcp {
            l.bind(true).unwrap()
        } else {
            l.start(3, 4)
        };
        fs::write(l.dir().join("next"), b"torn").unwrap();
        if tcp {
            reply(snapshot(&mut r, &l.tcp), 3, 4, 1);
        } else {
            l.v.publish_raw(&beat(id(4), 5, 1));
        }
        if tcp {
            assert!(finish(&mut r).is_err());
        } else {
            assert!(r.step().is_err());
        }
        assert_eq!(r.server().state(), ServerState::Failed);
        assert!(!r.server().is_publishable());
        assert!(r.step().is_err());
        drop(r);
        assert!(l.bind(false).is_err());
    }
}
#[test]
fn floor_overflow() {
    let mut l = Lab::new();
    l.opts.runtime.feed.session_id = SessionId::new(u64::MAX);
    drop(l.start(3, 4));
    assert!(l.bind(false).is_err());
}
#[test]
fn floor_replay() {
    let mut l = Lab::new();
    let mut r = l.start(3, 4);
    l.v.publish_raw(&beat(id(4), 5, 3));
    reply(snapshot(&mut r, &l.tcp), 4, 5, 1);
    replay(
        request(&mut r, &l.tcp, &ReplayRequest::new(STREAM, 2, 1).to_bytes()),
        5,
    );
    let s = snapshot(&mut r, &l.tcp);
    stale(&r, 3);
    assert_eq!(fs::read(l.file()).unwrap()[20..44], id(5).to_bytes());
    reply(s, 5, 6, 0);
    finish(&mut r).unwrap();
    assert_eq!(order_count(&r), 0);
}
#[test]
fn floor_initial_udp() {
    let mut l = Lab::new();
    let mut r = l.bind(true).unwrap();
    let s = snapshot(&mut r, &l.tcp);
    l.v.heartbeat(1);
    r.step().unwrap();
    let saved = fs::read(l.file()).unwrap();
    assert_eq!(saved[20..44], ID.to_bytes());
    reply(s, 3, 88, 1);
    assert!(finish(&mut r).is_err());
    assert!(!r.server().is_publishable());
    drop(r);
    assert_eq!(fs::read(l.file()).unwrap(), saved);
    let mut r = l.bind(false).unwrap();
    reply(snapshot(&mut r, &l.tcp), 3, 4, 0);
    finish(&mut r).unwrap();
}
