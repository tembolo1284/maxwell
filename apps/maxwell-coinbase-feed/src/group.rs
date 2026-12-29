//! Three independently sequenced feeds. Only the latest top of each book is shared.
use super::{
    Duration, Instant, Product, Result, monitor,
    stats::{Run, Stats},
};
use std::{
    io::{self, Write},
    sync::Mutex,
    thread,
};

#[derive(Clone, Copy, Debug)]
struct Top {
    id: u64,
    seq: u64,
    updates: u64,
    bid: i64,
    ask: i64,
    until: Instant,
}
type View = [Option<Top>; 3];

#[derive(Default)]
struct Board {
    latest: View,
    stop: bool,
    cut: Option<u64>,
    retired: Option<u64>,
    cut_at: Option<Instant>,
    recovery: Option<(u64, Duration)>,
}

impl Board {
    fn fresh(&self, now: Instant) -> View {
        self.latest.map(|x| x.filter(|t| now < t.until))
    }

    // Only the owning worker writes a slot. A missing side immediately withdraws it.
    fn update(&mut self, i: usize, id: u64, top: Option<Top>, now: Instant) -> bool {
        if self.stop || self.retired == Some(id) {
            return true;
        }
        if i == 1
            && self.retired.is_some_and(|old| id > old)
            && top.is_some_and(|t| t.id == id && now < t.until)
            && let Some(at) = self.cut_at.take()
        {
            self.recovery = Some((id, now.duration_since(at)));
        }
        self.latest[i] = top;
        if i == 1 && self.cut == Some(id) && self.fresh(now).iter().all(Option::is_some) {
            self.latest[i] = None;
            self.retired = Some(id);
            self.cut_at = Some(now);
            self.cut = None;
            return true;
        }
        false
    }
    fn shutdown(&mut self) {
        self.stop = true;
        self.latest = [None; 3];
    }
}

// Clear on normal return, I/O failure or thread unwind.
struct Slot<'a>(&'a Mutex<Board>, usize);
impl Drop for Slot<'_> {
    fn drop(&mut self) {
        if let Ok(mut b) = self.0.lock() {
            b.latest[self.1] = None;
        }
    }
}

fn worker(
    board: &Mutex<Board>,
    i: usize,
    first: u64,
    window: Duration,
    log: super::Log<'_>,
) -> bool {
    let product = Product::ALL[i];
    let mut totals = Run::default();
    let mut ok = false;
    for n in 0..3 {
        if board.lock().unwrap().stop {
            break;
        }
        let id = first + 3 * i as u64 + n;
        let mut stats = Stats::new();
        let slot = Slot(board, i);
        let result = monitor::drive(
            product,
            id,
            window,
            &mut stats,
            log,
            |watch, start, now, _, _| {
                // Preserve both original deadlines, including positive exchange lag.
                let until = start + now + watch.remaining(now)?;
                let top = watch.quote(now)?.map(|q| Top {
                    id: q.feed.session_id.raw(),
                    seq: q.sequence,
                    updates: q.updates,
                    bid: q.bid.0.raw(),
                    ask: q.ask.0.raw(),
                    until,
                });
                let mut b = board.lock().unwrap();
                Ok(b.update(i, id, top, Instant::now()))
            },
        );
        drop(slot);
        let (cut, stop) = {
            let b = board.lock().unwrap();
            (b.retired == Some(id), b.stop)
        };
        let label = totals.finish(cut, result.is_ok());
        stats.report(id, label, product.id());
        if let Err(e) = result {
            eprintln!("RETIRED product={} session={id} reason={e}", product.id());
            if let Some(log) = log {
                if let Ok(mut c) = log.lock()
                    && let Some(o) = &mut c.output
                    && let Err(err) = o.fault(i, id)
                {
                    eprintln!("Invalidation failed {err}");
                }
                board.lock().unwrap().shutdown();
                break;
            }
        } else if !cut {
            ok = stop;
            break;
        }
        if stop || n == 2 {
            break;
        }
        let pause = if cut { 1500 } else { 250 << n };
        thread::sleep(Duration::from_millis(pause));
    }
    totals.report(ok, product.id());
    ok
}

fn render(t: Option<Top>) -> String {
    match t {
        None => "-".into(),
        Some(t) => format!("{}:{}:{}:{}:{}", t.id, t.seq, t.updates, t.bid, t.ask),
    }
}

#[derive(Default)]
struct Readiness(Option<Instant>);
impl Readiness {
    fn stable(&mut self, now: Instant, ready: bool) -> bool {
        if !ready {
            self.0 = None;
            return false;
        }
        now.duration_since(*self.0.get_or_insert(now)) >= Duration::from_secs(1)
    }
}

fn sample(
    board: &Mutex<Board>,
    start: Instant,
    window: Duration,
    drill: bool,
    mut out: impl Write,
) -> Result<bool> {
    let mut state = Readiness::default();
    loop {
        let (now, view, retired, stable) = {
            let mut b = board.lock().unwrap();
            let now = Instant::now();
            if b.stop {
                return Ok(false);
            }
            let view = b.fresh(now);
            let stable = state.stable(now, view.iter().all(Option::is_some));
            if drill && stable && b.retired.is_none() {
                b.cut = view[1].map(|t| t.id);
            }
            (now, view, b.retired, stable)
        };
        let elapsed = now.duration_since(start);
        let [btc, eth, sol] = view.map(render);
        writeln!(
            out,
            "GROUP ms={} ready={} retired={} BTC-USD={btc} ETH-USD={eth} SOL-USD={sol}",
            elapsed.as_millis(),
            view.iter().all(Option::is_some),
            retired.unwrap_or(0)
        )?;
        if elapsed >= window {
            return Ok(
                stable && (!drill || retired.is_some_and(|id| view[1].is_some_and(|t| t.id > id)))
            );
        }
        thread::sleep((window - elapsed).min(Duration::from_millis(200)));
    }
}

pub(super) fn run(first: u64, seconds: u64, drill: bool, log: super::Log<'_>) -> Result<()> {
    if !(8..=1800).contains(&seconds) {
        return Err("expected 8..1800 seconds".into());
    }
    first.checked_add(8).ok_or("group session overflow")?;
    let window = Duration::from_secs(seconds);
    let board = &Mutex::new(Board::default());
    let start = Instant::now();
    let ok = thread::scope(|scope| -> Result<bool> {
        let handles = [0, 1, 2].map(|i| scope.spawn(move || worker(board, i, first, window, log)));
        let status = if log.is_some() {
            sample(board, start, window, drill, io::sink())
        } else {
            sample(board, start, window, drill, io::stdout())
        };
        board.lock().unwrap().shutdown();
        let joined = handles.map(|h| h.join().unwrap_or(false));
        Ok(status? && joined == [true; 3])
    })?;
    let b = board.lock().unwrap();
    if let (Some(old), Some((new, gap))) = (b.retired, b.recovery) {
        eprintln!(
            "RECOVERY product=ETH-USD old={old} new={new} gap_ns={}",
            gap.as_nanos()
        );
    }
    if log.is_none() {
        println!("GROUP_END ready=false ok={ok}");
    }
    if !ok {
        return Err("group did not finish healthy".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests;
