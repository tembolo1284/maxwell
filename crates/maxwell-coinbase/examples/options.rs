use maxwell_coinbase::options::{MAX_BYTES, Registry};
use std::io::Read;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut files = Vec::new();
    let (received, replies) = if let Some(t) = args.next() {
        if !(1..=3).contains(&args.len()) {
            return Err("usage: options RECEIVED_NS FILE [FILE [FILE]]".into());
        }
        for path in args {
            let mut b = Vec::new();
            std::fs::File::open(path)?
                .take(MAX_BYTES as u64 + 1)
                .read_to_end(&mut b)?;
            files.push(b);
        }
        (
            t.parse()?,
            files.iter().map(Vec::as_slice).collect::<Vec<_>>(),
        )
    } else {
        (
            1_798_640_323_000_000_000,
            include_str!("../tests/data/options.jsonl")
                .lines()
                .map(str::as_bytes)
                .collect(),
        )
    };
    let r = Registry::load(received, &replies)?;
    for c in r.history() {
        let k = c.key;
        println!(
            "OPTION {} {} {:?} {:?} {} {} {} {} {} {} {} {} {}",
            c.name,
            c.id,
            k.family,
            k.right,
            k.expiry_ns,
            k.strike_e8,
            c.strike_currency,
            c.premium_currency,
            c.settlement,
            c.index,
            c.multiplier_e8,
            c.min_amount_e8,
            c.tick_e8
        );
    }
    println!(
        "OPTIONS registered={} skipped={}",
        r.history().len(),
        r.skipped()
    );
    Ok(())
}
