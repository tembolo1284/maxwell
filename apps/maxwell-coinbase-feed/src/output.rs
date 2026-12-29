//! A bounded Maxwell subscriber. Only the writer thread touches stdout.
use super::{Product, Result, group, io, tape};
use maxwell_coinbase::watch::{Spot, State};
use maxwell_publisher::{
    BackpressurePolicy, EventKind, Publisher, PublisherConfig, SubscriberId, SubscriptionFilter,
};
use std::{
    io::Write,
    sync::{
        Arc, Mutex,
        mpsc::{self, SyncSender, TrySendError},
    },
    thread,
};

type Bus = Publisher<u32, Spot>;
pub(super) const CAP: usize = 256;
const OUT: SubscriberId = SubscriberId::new(1);
fn bus(cap: usize) -> io::Result<Bus> {
    let mut b = Bus::new(PublisherConfig {
        max_subscribers: 1,
        queue_capacity: cap,
        backpressure_policy: BackpressurePolicy::RejectPublication,
        ..Default::default()
    })
    .map_err(io::Error::other)?;
    b.subscribe(OUT, SubscriptionFilter::all())
        .map_err(io::Error::other)?;
    b.activate(OUT, 0).map_err(io::Error::other)?;
    Ok(b)
}
fn post(b: &mut Bus, s: Spot) -> io::Result<usize> {
    let kind = if matches!(s.state, State::Quote { .. }) {
        EventKind::Quote
    } else {
        EventKind::InstrumentStatus
    };
    let r = b
        .publish(Some(s.feed.stream_id.raw()), kind, s.receive_ns, s)
        .map_err(io::Error::other)?;
    if r.enqueued != 1 {
        return Err(io::Error::other("inactive subscriber"));
    }
    Ok(b.subscriber(OUT)
        .ok_or_else(|| io::Error::other("missing subscriber"))?
        .queue_len())
}
fn drain(b: &Mutex<Bus>, out: &mut impl Write) -> io::Result<()> {
    loop {
        let next = b
            .lock()
            .map_err(|_| io::Error::other("publisher poisoned"))?
            .pop(OUT)
            .map_err(io::Error::other)?;
        let Some(event) = next else { return Ok(()) };
        let s = event.payload;
        write!(
            out,
            "SPOT1 n={} product={} stream={} session={} sequence={} receive_ns={} exchange_ns={} price_dp={} size_dp={} frame={:?} ",
            event.sequence,
            s.product.id(),
            s.feed.stream_id.raw(),
            s.feed.session_id.raw(),
            s.sequence,
            s.receive_ns,
            s.exchange_ns,
            Product::PRICE_DECIMALS,
            Product::SIZE_DECIMALS,
            s.kind
        )?;
        match s.state {
            State::Quote {
                bid,
                ask,
                book_age_ns,
                ttl_ns,
            } => writeln!(
                out,
                "state=quote bid_e8={} bid_size_e8={} ask_e8={} ask_size_e8={} book_age_ns={book_age_ns} ttl_ns={ttl_ns}",
                bid.0.raw(),
                bid.1.raw(),
                ask.0.raw(),
                ask.1.raw()
            )?,
            reason => writeln!(out, "state=invalid reason={reason:?}")?,
        }
        out.flush()?;
    }
}

pub(super) struct Capture {
    pub tape: Option<tape::Tape>,
    pub output: Option<Output>,
}
pub(super) struct Output {
    queue: Arc<Mutex<Bus>>,
    wake: SyncSender<()>,
    last: [Option<Spot>; 3],
}
impl Output {
    fn start() -> io::Result<(Self, thread::JoinHandle<io::Result<()>>)> {
        let queue = Arc::new(Mutex::new(bus(CAP)?));
        let reader = queue.clone();
        let (wake, rx) = mpsc::sync_channel(1);
        let join = thread::Builder::new().spawn(move || {
            let mut out = io::stdout().lock();
            for () in rx {
                drain(&reader, &mut out)?;
            }
            Ok(())
        })?;
        Ok((
            Self {
                queue,
                wake,
                last: [None; 3],
            },
            join,
        ))
    }
    pub fn send(&mut self, s: Spot) -> Result<usize> {
        let i = Product::ALL
            .iter()
            .position(|p| *p == s.product)
            .ok_or("unknown product")?;
        let pending = post(
            &mut *self.queue.lock().map_err(|_| "publisher poisoned")?,
            s,
        )?;
        self.last[i] = Some(s);
        // Coalesce wakeups only. The queue retains each publication.
        match self.wake.try_send(()) {
            Ok(()) | Err(TrySendError::Full(())) => Ok(pending),
            Err(TrySendError::Disconnected(())) => Err("writer disconnected".into()),
        }
    }
    pub fn fault(&mut self, i: usize, id: u64) -> Result<()> {
        if let Some(mut s) = self.last[i]
            && s.feed.session_id.raw() == id
            && matches!(s.state, State::Quote { .. })
        {
            s.state = State::Fault;
            self.send(s)?;
        }
        Ok(())
    }
}

pub(super) fn capture(
    id: u64,
    seconds: u64,
    path: &str,
    drill: bool,
    publish: bool,
) -> Result<Vec<tape::Depth>> {
    if !(8..=60).contains(&seconds) {
        return Err("expected 8..60 seconds".into());
    }
    if std::path::Path::new(path).try_exists()? {
        return Err("destination exists".into());
    }
    let tape = tape::Tape::new(id, drill)?;
    let tape = stream(id, seconds, drill, Some(tape), publish)?.ok_or("missing tape")?;
    Ok(tape.save(path)?)
}

/// Exercise the live publisher without allocating the bounded v2 recorder.
pub(super) fn soak(id: u64, seconds: u64, drill: bool) -> Result<()> {
    stream(id, seconds, drill, None, true)?;
    Ok(())
}
fn stream(
    id: u64,
    seconds: u64,
    drill: bool,
    tape: Option<tape::Tape>,
    publish: bool,
) -> Result<Option<tape::Tape>> {
    let (output, join) = if publish {
        let (o, j) = Output::start()?;
        (Some(o), Some(j))
    } else {
        (None, None)
    };
    let log = Mutex::new(Capture { tape, output });
    let run = group::run(id, seconds, drill, Some(&log));
    let Capture { tape, output } = log.into_inner().map_err(|_| "recorder poisoned")?;
    drop(output);
    if let Some(j) = join {
        j.join().map_err(|_| "writer panicked")??;
    }
    run?;
    Ok(tape)
}
pub(super) fn replay(id: u64, path: &str) -> Result<()> {
    let events = tape::events(id, path)?;
    let mut b = Mutex::new(bus(1)?);
    let mut out = io::stdout().lock();
    for s in events {
        post(b.get_mut().map_err(|_| "publisher poisoned")?, s)?;
        drain(&b, &mut out)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
