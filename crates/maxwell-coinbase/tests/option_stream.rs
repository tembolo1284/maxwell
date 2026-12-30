use maxwell_coinbase::{
    chain::{
        Error, Frame,
        stream::{Event::*, MAX_FRAME, Stream},
    },
    options::Registry,
};
use serde_json::{Value, json};
const T: u64 = 1_798_644_220_000;
const MS: u64 = 1_000_000;
fn book() -> Registry<'static> {
    Registry::load(
        (T - 100_000) * MS,
        &[include_bytes!("data/chain-extra.json")],
    )
    .unwrap()
}
fn ack(s: &mut Stream<'_>, id: u64) -> Value {
    let sub: Value = serde_json::from_str(&s.start(id).unwrap()).unwrap();
    assert_eq!(sub["method"], "public/subscribe");
    let mut a = sub["params"]["channels"].as_array().unwrap().clone();
    assert_eq!(a.len(), 2);
    a.reverse();
    json!({"jsonrpc":"2.0","id":id,"usOut":T*1000,"testnet":false,"result":a})
}
fn msg(i: usize, t: u64) -> Value {
    let l = include_str!("data/chain.jsonl").lines().nth(4 + i).unwrap();
    let mut v: Value = serde_json::from_str(l).unwrap();
    let d = &mut v[1]["result"];
    d["timestamp"] = json!(t);
    let channel = format!("ticker.{}.100ms", d["instrument_name"].as_str().unwrap());
    json!({"jsonrpc":"2.0","method":"subscription","params":{"channel":channel,"data":d}})
}
fn push(
    s: &mut Stream<'_>,
    e: u64,
    t: u64,
    v: Value,
) -> Result<maxwell_coinbase::chain::stream::Event, Error> {
    s.push(
        e,
        Frame {
            received_ns: t * MS,
            raw: &serde_json::to_vec(&v).unwrap(),
        },
    )
}
fn online<'a>(b: &'a Registry<'static>) -> Stream<'a> {
    let mut s = Stream::new(&[b], 100 * MS).unwrap();
    let a = ack(&mut s, 1);
    assert_eq!(push(&mut s, 1, T, a), Ok(Ready));
    assert!(!s.complete());
    assert_eq!(push(&mut s, 1, T, msg(0, T)), Ok(Update(752935)));
    assert_eq!(push(&mut s, 1, T + 10, msg(1, T + 10)), Ok(Update(752936)));
    assert!(s.complete());
    s
}
#[test]
fn stream_ack() {
    let b = book();
    for n in 0..5 {
        let mut s = Stream::new(&[&b], MS).unwrap();
        let mut a = ack(&mut s, 1);
        match n {
            0 => a["id"] = json!(2),
            1 => a["testnet"] = json!(true),
            2 => a["result"][0] = a["result"][1].clone(),
            3 => a["result"] = json!([]),
            _ => a = msg(0, T),
        }
        assert!(push(&mut s, 1, T, a).is_err());
        assert_eq!(s.advance(T * MS), Err(Error::Session));
    }
}
#[test]
fn stream_silence() {
    let b = book();
    let mut s = online(&b);
    assert_eq!(s.advance((T + 100) * MS - 1), Ok(vec![]));
    assert_eq!(s.advance((T + 100) * MS), Ok(vec![752935]));
    assert_eq!(s.quotes().next().unwrap().contract.id, 752936);
    assert!(!s.complete());
    assert_eq!(
        push(&mut s, 1, T + 101, msg(0, T + 101)),
        Ok(Update(752935))
    );
    assert!(s.complete());
    assert_eq!(s.advance((T + 110) * MS), Ok(vec![752936]));
}
#[test]
fn stream_order() {
    let b = book();
    let mut s = online(&b);
    assert_eq!(push(&mut s, 1, T + 11, msg(0, T)), Ok(Repeat(752935)));
    assert_eq!(push(&mut s, 1, T + 12, msg(0, T - 13)), Ok(Late(752935)));
    let q = s.quotes().next().unwrap();
    assert_eq!((q.source_ns, q.received_ns), (T * MS, T * MS));
    assert_eq!(s.advance((T + 100) * MS), Ok(vec![752935]));
}
#[test]
fn stream_conflict() {
    let b = book();
    let mut s = online(&b);
    let mut v = msg(0, T);
    v["params"]["data"]["mark_iv"] = json!(49);
    for x in [v, msg(0, T)] {
        assert_eq!(
            push(&mut s, 1, T + 11, x),
            Ok(Invalid(752935, Error::Conflict))
        );
        assert_eq!(s.quotes().count(), 1);
    }
    assert_eq!(push(&mut s, 1, T + 12, msg(0, T + 1)), Ok(Update(752935)));
    assert!(s.complete());
}
#[test]
fn stream_isolation() {
    let b = book();
    for (k, v, e) in [
        ("best_bid_price", json!(601), Error::Side),
        ("state", json!("closed"), Error::Closed),
        ("instrument_name", json!("BTC-USD"), Error::Identity),
        ("timestamp", json!(T + 20), Error::Clock),
        ("mark_price", json!(-1), Error::Number),
        ("timestamp", json!(u64::MAX), Error::Clock),
    ] {
        let mut s = online(&b);
        let mut x = msg(0, T + 11);
        x["params"]["data"][k] = v;
        assert_eq!(push(&mut s, 1, T + 11, x), Ok(Invalid(752935, e)));
        assert_eq!(s.quotes().next().unwrap().contract.id, 752936);
    }
}
#[test]
fn stream_session() {
    let b = book();
    let mut s = online(&b);
    s.disconnect();
    assert_eq!(s.quotes().count(), 0);
    assert_eq!(s.start(1), Err(Error::Session));
    let a = ack(&mut s, 2);
    assert_eq!(push(&mut s, 2, T + 20, a), Ok(Ready));
    assert_eq!(push(&mut s, 2, T + 20, msg(0, T + 20)), Ok(Update(752935)));
    assert_eq!(
        push(&mut s, 1, T + 500, msg(1, T + 500)),
        Err(Error::Session)
    );
    assert!(!s.complete());
    assert_eq!(push(&mut s, 2, T + 21, msg(1, T + 21)), Ok(Update(752936)));
    assert!(s.complete());
}
#[test]
fn stream_clock() {
    let b = book();
    let mut s = online(&b);
    assert_eq!(
        push(&mut s, 1, T + 120, msg(0, T + 20)),
        Ok(Invalid(752935, Error::Stale))
    );
    assert_eq!(s.advance(T * MS), Err(Error::Clock));
    assert_eq!(s.quotes().count(), 0);
}
#[test]
fn stream_expiry() {
    let b = book();
    let mut s = online(&b);
    let end = 1_798_790_400_000;
    assert_eq!(
        push(&mut s, 1, end, msg(0, end)),
        Ok(Invalid(752935, Error::Expired))
    );
    assert_eq!(s.quotes().count(), 0);
}
#[test]
fn stream_limits() {
    let b = book();
    assert!(matches!(Stream::new(&[], MS), Err(Error::Incomplete)));
    assert!(matches!(Stream::new(&[&b, &b], MS), Err(Error::Duplicate)));
    assert!(matches!(Stream::new(&[&b], 0), Err(Error::Clock)));
    let mut s = online(&b);
    assert_eq!(
        s.push(
            1,
            Frame {
                received_ns: (T + 11) * MS,
                raw: &vec![0; MAX_FRAME + 1]
            }
        ),
        Err(Error::Capacity)
    );
    assert_eq!(s.quotes().count(), 0);
}
#[test]
fn stream_routing() {
    let b = book();
    let mut s = online(&b);
    let mut v = msg(0, T + 11);
    v["params"]["channel"] = json!("ticker.BTC_USDC-PERPETUAL.100ms");
    assert_eq!(push(&mut s, 1, T + 11, v), Err(Error::Identity));
    assert_eq!(s.quotes().count(), 0);
}
