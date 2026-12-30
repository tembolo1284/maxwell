#![forbid(unsafe_code)]
use maxwell_coinbase::Product;
use maxwell_core::{FeedId, ReceiveTimestamp, SessionId, StreamId};
use maxwell_replay::coinbase::{Journal, Snapshot};
use std::{
    io::{self, BufRead, Read, Write},
    net::TcpStream,
    time::{Duration, Instant},
};
use tungstenite::{Message, client_tls_with_config, protocol::WebSocketConfig};

use maxwell_replay::coinbase::tape;
type Log<'a> = Option<&'a std::sync::Mutex<output::Capture>>;
mod group;
mod monitor;
mod option_stream;
mod output;
mod stats;
const HOST: &str = "advanced-trade-ws.coinbase.com:443";

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn connect(host: &str) -> Result<TcpStream> {
    let proxy = std::env::var("WSS_PROXY").ok();
    let addr = match proxy.as_deref() {
        None | Some("") => host,
        Some(p) => p
            .strip_prefix("http://")
            .map(|s| s.trim_end_matches('/'))
            .filter(|s| !s.contains(['@', '/', '?', '#']))
            .ok_or("expected http://host:port proxy")?,
    };
    let mut s = TcpStream::connect(addr)?;
    let timeout = Some(Duration::from_secs(8));
    s.set_read_timeout(timeout)?;
    s.set_write_timeout(timeout)?;
    if addr != host {
        write!(s, "CONNECT {host} HTTP/1.1\r\nHost: {host}\r\n\r\n")?;
        let mut input = io::BufReader::new(&s).take(8192);
        let mut line = String::new();
        input.read_line(&mut line)?;
        if !line.starts_with("HTTP/1.1 200 ") && !line.starts_with("HTTP/1.0 200 ") {
            return Err("proxy refused tunnel".into());
        }
        loop {
            line.clear();
            if input.read_line(&mut line)? == 0 {
                return Err("incomplete proxy response".into());
            }
            if line == "\r\n" {
                break;
            }
        }
    }
    Ok(s)
}

fn open(
    product: Product,
) -> Result<tungstenite::WebSocket<tungstenite::stream::MaybeTlsStream<TcpStream>>> {
    let config = WebSocketConfig::default()
        .max_frame_size(Some(16 << 20))
        .max_message_size(Some(16 << 20));
    let (mut ws, _) = client_tls_with_config(
        "wss://advanced-trade-ws.coinbase.com/",
        connect(HOST)?,
        Some(config),
        None,
    )
    .map_err(|e| format!("WebSocket handshake failed {e}"))?;
    let sub = format!(
        r#"{{"type":"subscribe","channel":"level2","product_ids":["{}"]}}"#,
        product.id()
    );
    ws.send(Message::Text(sub.into()))?;
    Ok(ws)
}

fn capture(j: Journal, path: &str) -> Result<Snapshot> {
    let start = Instant::now();
    let mut ws = open(Product::BtcUsd)?;
    let snapshot = j.record_public(path, || {
        loop {
            let m = ws.read().map_err(io::Error::other)?;
            let t = ReceiveTimestamp::now().map_err(io::Error::other)?.raw();
            if start.elapsed() > Duration::from_secs(30) {
                return Err(io::ErrorKind::TimedOut.into());
            }
            match m {
                Message::Text(text) => return Ok((t, text)),
                Message::Ping(_) => ws.flush().map_err(io::Error::other)?,
                Message::Pong(_) => (),
                _ => return Err(io::Error::other("expected public text message")),
            }
        }
    })?;
    let _ = ws.close(None);
    Ok(snapshot)
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    if let [_, mode, path] = args.as_slice()
        && matches!(mode.as_str(), "option-drill" | "option-replay")
    {
        return option_stream::run(path, mode == "option-drill", None);
    }
    if let [_, mode, path, received, file] = args.as_slice()
        && mode == "option-drill"
    {
        return option_stream::run(path, true, Some((received.parse()?, file)));
    }
    if let [_, mode, name, received, now, age] = args.as_slice()
        && mode == "check-perp"
    {
        use maxwell_coinbase::perp::{Ages, Funding, Perp};
        let p = name.parse::<Perp>()?;
        let a = age.parse::<u64>()?;
        let mut raw = Vec::new();
        io::stdin().take(65537).read_to_end(&mut raw)?;
        let o = p.observe(
            &raw,
            received.parse()?,
            now.parse()?,
            Ages {
                mark_ns: a,
                index_ns: a,
                funding_ns: a,
            },
        )?;
        println!(
            "PERP id={name} venue={} quote={} source_ns={} received_ns={} mark_e8={} index_e8={} current_funding_e12={} effective_ns={} basis_ns={}",
            Perp::VENUE,
            Perp::QUOTE,
            o.source_ns,
            o.received_ns,
            o.mark_e8,
            o.index_e8,
            o.funding.rate_e12,
            o.funding.effective_ns,
            Funding::BASIS_NS
        );
        return Ok(());
    }
    if let [_, mode] = args.as_slice()
        && mode == "check-dated"
    {
        use maxwell_coinbase::dated::Contract;
        let mut raw = Vec::new();
        io::stdin().take(65537).read_to_end(&mut raw)?;
        let c = Contract::parse(&raw)?;
        println!(
            "DATED id={} venue={} underlying={} quote={} multiplier_e8={} tick_e8={} step_contracts={} expiry_ns={} settlement={} currency={}",
            c.id(),
            Contract::VENUE,
            c.underlying(),
            Contract::QUOTE,
            c.multiplier_e8(),
            c.tick_e8(),
            Contract::STEP_CONTRACTS,
            c.expiry_ns(),
            Contract::SETTLEMENT,
            Contract::SETTLEMENT_CURRENCY
        );
        return Ok(());
    }
    if let [_, mode, name] = args.as_slice()
        && mode == "check-product"
    {
        let product = name.parse::<Product>()?;
        let mut data = Vec::new();
        io::stdin().take(65537).read_to_end(&mut data)?;
        product.check_metadata(&data)?;
        let inc = product.increments();
        println!(
            "PRODUCT id={name} stream={} price_dp={} size_dp={} tick_e8={} base_step_e8={} quote_step_e8={}",
            product.monitor_stream(),
            Product::PRICE_DECIMALS,
            Product::SIZE_DECIMALS,
            inc.price_e8,
            inc.base_e8,
            inc.quote_e8
        );
        return Ok(());
    }
    let [_, mode, id, path, rest @ ..] = args.as_slice() else {
        return Err("expected capture|replay ID FILE or watch|drill ID SECONDS [PRODUCT] or group ID SECONDS [drill] or check-perp ID RECEIVED_NS NOW_NS MAX_AGE_NS or check-dated or check-product PRODUCT or capture-group ID SECONDS FILE [drill] or replay-group ID FILE or publish-group ID SECONDS FILE [drill] or replay-events ID FILE or soak ID SECONDS [drill]".into());
    };
    let id: u64 = id.parse()?;
    if mode == "replay-events" && rest.is_empty() {
        return output::replay(id, path);
    }
    if mode == "publish-group" {
        let (file, drill) = match rest {
            [f] => (f, false),
            [f, d] if d == "drill" => (f, true),
            _ => return Err("expected publish-group ID SECONDS FILE [drill]".into()),
        };
        output::capture(id, path.parse()?, file, drill, true)?;
        return Ok(());
    }
    if matches!(mode.as_str(), "capture-group" | "replay-group") {
        let books = match (mode.as_str(), rest) {
            ("replay-group", []) => tape::replay(id, path)?,
            ("capture-group", [file]) => output::capture(id, path.parse()?, file, false, false)?,
            ("capture-group", [file, v]) if v == "drill" => {
                output::capture(id, path.parse()?, file, true, false)?
            }
            _ => {
                return Err(
                    "expected capture-group ID SECONDS FILE [drill] or replay-group ID FILE".into(),
                );
            }
        };
        let mut out = io::BufWriter::new(io::stdout().lock());
        for b in books {
            writeln!(
                out,
                "BOOK product={} session={} sequence={} receive_ns={} exchange_ns={} bids={} asks={}",
                b.product.id(),
                b.session,
                b.sequence,
                b.receive_ns,
                b.exchange_ns,
                b.bids.len(),
                b.asks.len()
            )?;
            for (side, levels) in [("bid", b.bids), ("ask", b.asks)] {
                for (p, q) in levels {
                    writeln!(out, "{side} {} {}", p.raw(), q.raw())?;
                }
            }
        }
        out.flush()?;
        return Ok(());
    }
    if mode == "group" || mode == "soak" {
        let drill = match rest {
            [] => false,
            [v] if v == "drill" => true,
            _ => return Err("expected group|soak ID SECONDS [drill]".into()),
        };
        if mode == "soak" {
            return output::soak(id, path.parse()?, drill);
        }
        return group::run(id, path.parse()?, drill, None);
    }
    if matches!(mode.as_str(), "watch" | "drill") {
        let product = match rest {
            [] => Product::BtcUsd,
            [name] => name.parse()?,
            _ => return Err("expected one product".into()),
        };
        return monitor::run(id, path.parse()?, mode == "drill", product);
    }
    if !rest.is_empty() {
        return Err("journal v1 is BTC-USD only".into());
    }
    let j = Journal {
        feed: FeedId::new(StreamId::new(8), SessionId::new(id)),
        recording_id: id,
    };
    let s = match mode.as_str() {
        "capture" => capture(j, path)?,
        "replay" => j.replay_public(path)?,
        _ => return Err("expected capture|replay ID FILE".into()),
    };
    let mut out = io::BufWriter::new(io::stdout().lock());
    writeln!(
        out,
        "PUBLIC BTC-USD id={id} frames={} sequence={} receive_ns={} exchange_ns={} bids={} asks={} best_bid={:?} best_ask={:?}",
        s.frames,
        s.sequence,
        s.receive_ns,
        s.exchange_ns,
        s.bids.len(),
        s.asks.len(),
        s.bids.first(),
        s.asks.first()
    )?;
    for (side, levels) in [("bid", s.bids), ("ask", s.asks)] {
        for (p, q) in levels {
            writeln!(out, "{side} {} {}", p.raw(), q.raw())?;
        }
    }
    out.flush()?;
    Ok(())
}
