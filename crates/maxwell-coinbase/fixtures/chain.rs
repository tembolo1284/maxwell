use Family::*;
use maxwell_coinbase::{
    chain::{Frame, Limits},
    options::{Family, Registry},
};
use serde_json::value::RawValue;
pub const SETS: [(Family, usize, usize); 5] = [
    (BtcUsdc, 0, 6),
    (EthUsdc, 6, 4),
    (SolUsdc, 10, 4),
    (BtcInverse, 14, 4),
    (EthInverse, 18, 4),
];
pub const LIMITS: Limits = Limits {
    age_ns: 30_000_000_000,
    span_ns: 30_000_000_000,
};
pub fn registry(f: Family) -> Registry<'static> {
    let mut a: Vec<_> = include_str!("../tests/data/options.jsonl")
        .lines()
        .map(str::as_bytes)
        .collect();
    if f == BtcUsdc {
        a.truncate(1);
        a.push(include_bytes!("../tests/data/chain-extra.json"));
    }
    Registry::load(1_798_640_323_000_000_000, &a).unwrap()
}
pub fn sample(n: usize) -> (Family, Vec<Frame<'static>>, u64) {
    let (f, start, count) = SETS[n];
    let rows: Vec<_> = include_str!("../tests/data/chain.jsonl")
        .lines()
        .skip(start)
        .take(count)
        .map(|s| {
            let (received_ns, r): (u64, &RawValue) = serde_json::from_str(s).unwrap();
            Frame {
                received_ns,
                raw: r.get().as_bytes(),
            }
        })
        .collect();
    let now = rows.last().unwrap().received_ns;
    (f, rows, now)
}
