use super::{
    Duration, FeedId, Instant, Message, ReceiveTimestamp, Result, SessionId, StreamId, open,
};
use crate::stats::{Run, Stats};
use maxwell_coinbase::Product;
use maxwell_coinbase::watch::{Kind, Watch};
use tungstenite::stream::MaybeTlsStream;

const BEATS: &str = r#"{"type":"subscribe","channel":"heartbeats"}"#;

pub fn run(first: u64, seconds: u64, drill: bool, product: Product) -> Result<()> {
    let limit = if drill { 300 } else { 1800 };
    if !(4..=limit).contains(&seconds) {
        return Err(format!("expected 4..{limit} seconds").into());
    }
    let mut totals = Run::default();
    let status = retry(
        product.id(),
        first,
        drill,
        |id, cut| {
            let mut stats = Stats::new();
            let result = session(product, id, Duration::from_secs(seconds), cut, &mut stats);
            let label = totals.finish(cut, result.is_ok());
            stats.report(id, label, product.id());
            result
        },
        std::thread::sleep,
    );
    totals.report(status.is_ok(), product.id());
    status
}

fn retry(
    product: &str,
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
                println!("DRILL retired={id} product={product}");
                cut = false;
            }
            Ok(()) => {
                println!("COMPLETE session={id} product={product}");
                return Ok(());
            }
            Err(e) => eprintln!("RETIRED session={id} product={product} reason={e}"),
        }
        if n < 2 {
            pause(Duration::from_millis(250 << n));
        }
    }
    Err("three attempts exhausted".into())
}

fn session(
    product: Product,
    id: u64,
    window: Duration,
    cut: bool,
    stats: &mut Stats,
) -> Result<()> {
    let mut reports = 0;
    drive(
        product,
        id,
        window,
        stats,
        None,
        |state, _, now, beat, peak| {
            if !beat {
                return Ok(false);
            }
            let Some(q) = state.quote(now)? else {
                return Ok(false);
            };
            reports += 1;
            let (bid, ask) = (q.bid.0.raw(), q.ask.0.raw());
            // Preserve old diagnostics only when both prices have exact cent equivalents.
            let cents = if bid % 1_000_000 == 0 && ask % 1_000_000 == 0 {
                format!(
                    " bid_cents={} ask_cents={}",
                    bid / 1_000_000,
                    ask / 1_000_000
                )
            } else {
                String::new()
            };
            println!(
                "HEALTHY session={id} seq={} heartbeat={} updates={} book_age_us={} offset_ns={} peak_ingest_us={}{cents} bid_e8={bid} ask_e8={ask} price_dp={} product={} stream={}",
                q.sequence,
                q.counter,
                q.updates,
                q.book_age.as_micros(),
                q.offset_ns,
                peak.as_micros(),
                Product::PRICE_DECIMALS,
                q.product.id(),
                q.feed.stream_id.raw()
            );
            Ok((cut && reports >= 2) || (!cut && reports >= 3 && now >= window))
        },
    )
}

/// The callback sees every accepted frame. Returning true retires this socket.
pub(super) fn drive(
    product: Product,
    id: u64,
    window: Duration,
    stats: &mut Stats,
    log: super::Log<'_>,
    mut visit: impl FnMut(&mut Watch, Instant, Duration, bool, Duration) -> Result<bool>,
) -> Result<()> {
    let recording = match log {
        Some(c) => c.lock().map_err(|_| "recorder poisoned")?.tape.is_some(),
        None => false,
    };
    let mut ws = open(product)?;
    ws.send(Message::Text(BEATS.into()))?;
    let start = Instant::now();
    stats.start = Some(start);
    let mut state = Watch::for_product(
        FeedId::new(StreamId::new(product.monitor_stream()), SessionId::new(id)),
        product,
    );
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
        let done = visit(&mut state, start, now, beat, peak)?;
        if let Some(log) = log {
            let end = if done && recording {
                Some(super::tape::Depth::capture(
                    &mut state,
                    now,
                    wall,
                    sample.offset_ns,
                )?)
            } else {
                None
            };
            let mut log = log.lock().map_err(|_| "recorder poisoned")?;
            if let Some(tape) = &mut log.tape {
                tape.push(product, id, arrival, wall, text.as_bytes(), end)?;
            }
            if let Some(o) = &mut log.output {
                let event = state
                    .spot(start.elapsed(), done)?
                    .ok_or("missing live event")?;
                let pending = o.send(event)?;
                stats.submitted(start.elapsed() - arrival, pending);
            }
        }
        if done {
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
                "BTC-USD",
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
        assert!(retry("BTC-USD", u64::MAX, false, |_, _| panic!(), |_| panic!()).is_err());
    }
    #[test]
    fn drill_requires_second_healthy_session() {
        let mut calls = vec![];
        retry(
            "SOL-USD",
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
                "ETH-USD",
                1,
                true,
                |_, cut| if cut { Ok(()) } else { Err("offline".into()) },
                |_| {}
            )
            .is_err()
        );
    }
}
