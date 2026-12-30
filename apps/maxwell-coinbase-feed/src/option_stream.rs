//! Bounded public options drill with deterministic offline replay.
use super::{
    Duration, Instant, Message, Read, ReceiveTimestamp, Result, TcpStream, WebSocketConfig, Write,
    client_tls_with_config, connect, io, stats,
};
use maxwell_coinbase::{
    chain::{
        Frame,
        stream::{Event, MAX_FRAME, Stream},
    },
    options::Registry,
};
use std::fs::File;
use tungstenite::{WebSocket, stream::MaybeTlsStream};
type Socket = WebSocket<MaybeTlsStream<TcpStream>>;
const URL: &str = "wss://streams.drb.coinbase.com/ws/api/v2";
const MAGIC: &[u8] = b"MOPT1";
const LOST: u32 = u32::MAX;

fn open(sub: String) -> Result<Socket> {
    let cfg = WebSocketConfig::default()
        .max_frame_size(Some(MAX_FRAME))
        .max_message_size(Some(MAX_FRAME));
    let (mut ws, _) = client_tls_with_config(
        URL,
        connect("streams.drb.coinbase.com:443")?,
        Some(cfg),
        None,
    )
    .map_err(|_| "option handshake failed")?;
    let MaybeTlsStream::NativeTls(tls) = ws.get_ref() else {
        return Err("TLS required".into());
    };
    tls.get_ref()
        .set_read_timeout(Some(Duration::from_secs(1)))?;
    ws.send(Message::Text(sub.into()))?;
    Ok(ws)
}

enum Tape {
    Save(io::BufWriter<File>),
    Load(io::BufReader<File>),
}
impl Tape {
    fn marker(&mut self, m: &[u8]) -> Result<()> {
        match self {
            Self::Save(w) => w.write_all(m)?,
            Self::Load(r) => {
                let mut v = vec![0; m.len()];
                r.read_exact(&mut v)?;
                if v != m {
                    return Err("bad options tape marker".into());
                }
            }
        }
        Ok(())
    }
    fn finish(&mut self) -> Result<()> {
        self.marker(b"DONE")?;
        match self {
            Self::Save(w) => {
                w.flush()?;
                w.get_ref().sync_all()?;
            }
            Self::Load(r) => {
                if r.read(&mut [0])? != 0 {
                    return Err("trailing data".into());
                }
            }
        }
        Ok(())
    }
    // Zero length advances time. LOST retires this generation.
    fn next(
        &mut self,
        ws: Option<&mut Socket>,
        buf: &mut [u8],
        left: &mut usize,
    ) -> Result<(u64, u32)> {
        let mut h = [0; 12];
        match self {
            Self::Load(r) => r.read_exact(&mut h)?,
            Self::Save(_) => {
                let n = match ws {
                    None => LOST,
                    Some(s) => match s.read() {
                        Ok(Message::Text(t)) if !t.is_empty() && t.len() <= buf.len() => {
                            buf[..t.len()].copy_from_slice(t.as_bytes());
                            t.len() as u32
                        }
                        Ok(Message::Ping(_)) => {
                            if s.flush().is_ok() {
                                0
                            } else {
                                LOST
                            }
                        }
                        Ok(Message::Pong(_)) => 0,
                        Err(tungstenite::Error::Io(e))
                            if matches!(
                                e.kind(),
                                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                            ) =>
                        {
                            0
                        }
                        _ => LOST,
                    },
                };
                h[..8].copy_from_slice(&ReceiveTimestamp::now()?.raw().to_be_bytes());
                h[8..].copy_from_slice(&n.to_be_bytes());
            }
        }
        let at = u64::from_be_bytes(h[..8].try_into()?);
        let n = u32::from_be_bytes(h[8..].try_into()?);
        let len = if n == LOST { 0 } else { n as usize };
        if at == 0 || len > buf.len() {
            return Err("invalid record".into());
        }
        *left = left
            .checked_sub(12 + len)
            .ok_or("options tape byte limit")?;
        match self {
            Self::Load(r) => r.read_exact(&mut buf[..len])?,
            Self::Save(w) => {
                w.write_all(&h)?;
                w.write_all(&buf[..len])?;
            }
        }
        Ok((at, n))
    }
}
pub fn run(path: &str, live: bool, custom: Option<(u64, &str)>) -> Result<()> {
    let mut data = Vec::new();
    let mut header = [0; 12];
    if let Some((ts, file)) = custom {
        File::open(file)?.take(4_194_305).read_to_end(&mut data)?;
        if data.is_empty() || data.len() > 4_194_304 || ts == 0 {
            return Err("bad catalog".into());
        }
        header[..8].copy_from_slice(&ts.to_be_bytes());
        header[8..].copy_from_slice(&(data.len() as u32).to_be_bytes());
    }
    let mut tape = if live {
        Tape::Save(io::BufWriter::new(File::create_new(path)?))
    } else {
        Tape::Load(io::BufReader::new(File::open(path)?))
    };
    tape.marker(MAGIC)?;
    match &mut tape {
        Tape::Save(w) => {
            w.write_all(&header)?;
            w.write_all(&data)?;
        }
        Tape::Load(r) => {
            r.read_exact(&mut header)?;
            let n = u32::from_be_bytes(header[8..].try_into()?) as usize;
            if n > 4_194_304 {
                return Err("oversize catalog".into());
            }
            data.resize(n, 0);
            r.read_exact(&mut data)?;
        }
    }
    let ts = u64::from_be_bytes(header[..8].try_into()?);
    let books = if data.is_empty() {
        if ts != 0 {
            return Err("missing catalog".into());
        }
        let raw: Vec<_> = include_str!("../../../crates/maxwell-coinbase/tests/data/options.jsonl")
            .lines()
            .map(str::as_bytes)
            .collect();
        let fixed = 1_798_640_323_000_000_000;
        vec![
            Registry::load(fixed, &raw)?,
            Registry::load(
                fixed,
                &[include_bytes!(
                    "../../../crates/maxwell-coinbase/tests/data/chain-extra.json"
                )],
            )?,
        ]
    } else {
        vec![Registry::load(ts, &[&data])?]
    };
    let mut feed = Stream::new(&books.iter().collect::<Vec<_>>(), 10_000_000_000)
        .map_err(|e| format!("{e:?}"))?;
    if live {
        let now = ReceiveTimestamp::now()?.raw();
        if now < ts
            || books
                .iter()
                .flat_map(Registry::history)
                .any(|c| c.key.expiry_ns <= now)
        {
            return Err("future catalog or expired contracts".into());
        }
    }
    let mut hist = stats::timing();
    let mut buf = vec![0; MAX_FRAME];
    let (mut records, mut left, mut done) = (0, 32usize << 20, 0);
    let mut out = io::BufWriter::new(io::stdout().lock());
    for epoch in 1..=4 {
        let sub = feed.start(epoch).map_err(|e| format!("{e:?}"))?;
        let mut socket = if live {
            if epoch > 1 {
                std::thread::sleep(Duration::from_millis(250 * epoch))
            }
            open(sub).map_err(|e| eprintln!("connect {e}")).ok()
        } else {
            None
        };
        let start = Instant::now();
        let mut updates = 0;
        let mut invalid = 0;
        loop {
            if records >= 8192 {
                return Err("record limit".into());
            }
            if start.elapsed() > Duration::from_secs(90) {
                socket = None
            }
            let (at, n) = tape.next(socket.as_mut(), &mut buf, &mut left)?;
            records += 1;
            let expired = feed.advance(at).map_err(|e| format!("{e:?}"))?;
            for id in expired {
                writeln!(out, "EXPIRE {epoch} {at} id={id}")?;
            }
            if n == LOST {
                break;
            }
            if n == 0 {
                continue;
            }
            let begin = Instant::now();
            let ev = feed
                .push(
                    epoch,
                    Frame {
                        received_ns: at,
                        raw: &buf[..n as usize],
                    },
                )
                .map_err(|e| format!("frame {records} {e:?}"))?;
            let cost = begin.elapsed().as_nanos() as u64;
            match ev {
                Event::Update(id) => {
                    hist.record(cost);
                    updates += 1;
                    let q = feed
                        .quotes()
                        .find(|q| q.contract.id == id)
                        .ok_or("missing update")?;
                    writeln!(out, "UPDATE {epoch} {q:?}")?;
                }
                Event::Invalid(_, _) => {
                    invalid += 1;
                    writeln!(out, "EVENT {epoch} {at} {ev:?}")?;
                }
                _ => writeln!(out, "EVENT {epoch} {at} {ev:?}")?,
            }
            if updates >= 512 && feed.complete() {
                done += 1;
                writeln!(
                    out,
                    "COMPLETE epoch={epoch} updates={updates} invalid={invalid} fresh={}",
                    feed.quotes().count()
                )?;
                break;
            }
        }
        feed.disconnect();
        writeln!(out, "RETIRED epoch={epoch} fresh={}", feed.quotes().count())?;
        if let Some(mut ws) = socket {
            let _ = ws.close(None);
        }
        if done == 2 {
            tape.finish()?;
            writeln!(out, "RECOVERED sessions={done} records={records}")?;
            out.flush()?;
            let h = hist.snapshot();
            eprintln!(
                "TIMING live={live} n={} p99_le_ns={} p999_le_ns={} max_ns={}",
                h.count,
                h.p99().unwrap(),
                h.p999().unwrap(),
                h.max.unwrap()
            );
            return Ok(());
        }
    }
    Err("option recovery exhausted".into())
}
