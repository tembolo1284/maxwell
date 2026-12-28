use super::{
    Duration, FeedId, Instant, Message, ReceiveTimestamp, Result, SessionId, StreamId, open,
};
use crate::stats::{Run, Stats};
use maxwell_coinbase::watch::{Kind, Watch};
use tungstenite::stream::MaybeTlsStream;

const BEATS: &str = r#"{"type":"subscribe","channel":"heartbeats"}"#;

pub fn run(first: u64, seconds: u64, drill: bool) -> Result<()> {
    let limit = if drill { 300 } else { 1800 };
    if !(4..=limit).contains(&seconds) {
        return Err(format!("expected 4..{limit} seconds").into());
    }
    let mut totals = Run::default();
    let status = retry(
        first,
        drill,
        |id, cut| {
            let mut stats = Stats::new();
            let result = session(id, Duration::from_secs(seconds), cut, &mut stats);
            let label = totals.finish(cut, result.is_ok());
            stats.report(id, label);
            result
        },
        std::thread::sleep,
    );
    totals.report(status.is_ok());
    status
}

fn retry(
    first: u64,
    mut cut: bool,
    mut attempt: impl FnMut(u64, bool) -> Result<()>,
    pause: impl Fn(Duration),
) -> Result<()> {
    first.checked_add(2).ok_or("session overflow")?;
    for n in 0..3 {
        let id = first + n;
        match attempt(id, cut) {
            Ok(()) if cut => {
                println!("DRILL retired={id}");
                cut = false;
            }
            Ok(()) => {
                println!("COMPLETE session={id}");
                return Ok(());
            }
            Err(e) => eprintln!("RETIRED session={id} reason={e}"),
        }
        if n < 2 {
            pause(Duration::from_millis(250 << n));
        }
    }
    Err("three attempts exhausted".into())
}

fn session(id: u64, window: Duration, cut: bool, stats: &mut Stats) -> Result<()> {
    let mut ws = open()?;
    ws.send(Message::Text(BEATS.into()))?;
    let start = Instant::now();
    stats.start = Some(start);
    let mut state = Watch::new(FeedId::new(StreamId::new(9), SessionId::new(id)));
    let mut reports = 0;
    let mut peak = Duration::ZERO;
    loop {
        let budget = state.remaining(start.elapsed())?;
        let MaybeTlsStream::NativeTls(tls) = ws.get_ref() else {
            return Err("TLS required".into());
        };
        tls.get_ref().set_read_timeout(Some(budget))?;
        let frame = ws.read()?;
        let arrival = start.elapsed();
        if arrival >= window + Duration::from_secs(3) {
            return Err("health window expired".into());
        }
        let text = match frame {
            Message::Text(t) => t,
            Message::Ping(_) => {
                ws.flush()?;
                continue;
            }
            Message::Pong(_) => continue,
            _ => return Err("connection closed or non-text message".into()),
        };
        let wall = ReceiveTimestamp::now()?.raw();
        let begin = Instant::now();
        let result = state.observe(arrival, wall, text.as_bytes());
        let cost = begin.elapsed();
        stats.clock(arrival, wall);
        let sample = result?;
        stats.record(wall, sample, arrival, cost);
        let beat = sample.kind == Kind::Heartbeat;
        let now = start.elapsed();
        peak = peak.max(now - arrival);
        if !beat {
            continue;
        }
        let Some(q) = state.quote(now)? else {
            continue;
        };
        reports += 1;
        println!(
            "HEALTHY session={id} seq={} heartbeat={} updates={} book_age_us={} offset_ns={} peak_ingest_us={} bid_cents={} ask_cents={}",
            q.sequence,
            q.counter,
            q.updates,
            q.book_age.as_micros(),
            q.offset_ns,
            peak.as_micros(),
            q.bid.0.raw(),
            q.ask.0.raw()
        );
        if (cut && reports >= 2) || (!cut && reports >= 3 && now >= window) {
            state.retire();
            let _ = ws.close(None);
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn retry_limits_and_delays() {
        let mut ids = Vec::new();
        let delays = std::cell::RefCell::new(Vec::new());
        assert!(
            retry(
                20,
                false,
                |id, _| {
                    ids.push(id);
                    Err("disconnect".into())
                },
                |d| delays.borrow_mut().push(d.as_millis())
            )
            .is_err()
        );
        assert_eq!(ids, [20, 21, 22]);
        assert_eq!(delays.into_inner(), [250, 500]);
        assert!(retry(u64::MAX, false, |_, _| panic!(), |_| panic!()).is_err());
    }
    #[test]
    fn drill_requires_second_healthy_session() {
        let mut calls = vec![];
        retry(
            42,
            true,
            |id, cut| {
                calls.push((id, cut));
                if id == 43 { Err("gap".into()) } else { Ok(()) }
            },
            |_| {},
        )
        .unwrap();
        assert_eq!(calls, [(42, true), (43, false), (44, false)]);
        assert!(
            retry(
                1,
                true,
                |_, cut| if cut { Ok(()) } else { Err("offline".into()) },
                |_| {}
            )
            .is_err()
        );
    }
}
