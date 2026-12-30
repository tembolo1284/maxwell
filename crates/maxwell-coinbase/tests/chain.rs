#[path = "../fixtures/chain.rs"]
mod data;
use data::*;
use maxwell_coinbase::{
    chain::*,
    options::{Family::*, Registry, Right},
};
const WIDE: Limits = Limits {
    age_ns: u64::MAX,
    span_ns: u64::MAX,
};

fn edit<'a>(book: &'a Registry<'a>, i: usize, from: &str, to: &str) -> Result<Chain<'a>, Error> {
    let (f, mut frames, now) = sample(0);
    let raw = std::str::from_utf8(frames[i].raw)
        .unwrap()
        .replacen(from, to, 1);
    assert_ne!(raw.as_bytes(), frames[i].raw);
    frames[i].raw = raw.as_bytes();
    Chain::build(book, f, &frames, now, LIMITS)
}
fn reject(from: &str, to: &str, e: Error) {
    assert_eq!(
        edit(&registry(BtcUsdc), 0, from, to).unwrap_err(),
        e,
        "{from}"
    );
}
#[test]
fn chain_replay() {
    let mut count = 0;
    for n in 0..SETS.len() {
        let (f, mut a, t) = sample(n);
        let b = registry(f);
        let s = Chain::build(&b, f, &a, t, LIMITS).unwrap();
        for _ in 0..a.len() {
            a.rotate_left(1);
            assert_eq!(s, Chain::build(&b, f, &a, t, LIMITS).unwrap());
        }
        for q in s.history() {
            assert_eq!(q.contract.key.family, f);
            assert_eq!(s.get(&q.contract.key), Some(q));
            count += 1;
        }
    }
    assert_eq!(count, 22);
}
#[test]
fn chain_order() {
    let (f, a, t) = sample(0);
    let b = registry(f);
    let s = Chain::build(&b, f, &a, t, LIMITS).unwrap();
    assert_eq!(
        s.history().map(|q| q.contract.id).collect::<Vec<_>>(),
        [752933, 752934, 752935, 752936, 740632, 740633]
    );
    let q = s.history().next().unwrap();
    assert_eq!(q.contract.key.right, Right::Call);
    assert_eq!(
        (q.index_e8, q.underlying_e8),
        (4_887_457_000_000, 4_888_052_000_000)
    );
    assert_eq!(
        (q.open_interest_e8, q.volume_24h_e8),
        (1_504_000_000, 35_000_000)
    );
    assert_eq!(q.mark_iv_pct_e8, 4_944_000_000);
    assert_eq!(
        (q.greeks.gamma_e8, q.greeks.theta_e8),
        (20762, -16_610_604_000)
    );
}
#[test]
fn chain_identity() {
    reject("752933", "752934", Error::Identity);
    reject("48000-C", "48000-P", Error::Identity);
    reject(
        "BTC_USDC-1JAN27-48000-C",
        "BTC_USDC-PERPETUAL",
        Error::Identity,
    );
    reject("index\":\"BTC_USDC", "index\":\"BTC", Error::Identity);
    reject("\"open\"", "\"closed\"", Error::Closed);
    let (_, a, t) = sample(4);
    assert_eq!(
        Chain::build(&registry(EthUsdc), EthUsdc, &a, t, LIMITS),
        Err(Error::Identity)
    );
}
#[test]
fn chain_completeness() {
    let (f, mut a, t) = sample(0);
    let b = registry(f);
    assert_eq!(
        Chain::build(&b, f, &a[1..], t, LIMITS),
        Err(Error::Incomplete)
    );
    a[5] = a[0];
    assert_eq!(Chain::build(&b, f, &a, t, LIMITS), Err(Error::Duplicate));
    assert_eq!(
        Chain::build(&b, f, &vec![a[0]; 4097], t, LIMITS),
        Err(Error::Capacity)
    );
}
#[test]
fn chain_grid() {
    reject("1140.0", "1141", Error::Side);
    reject("7.21", "7.211", Error::Side);
    reject("7.21", "0", Error::Side);
    assert_eq!(
        edit(&registry(BtcUsdc), 2, "3640.0", "3645"),
        Err(Error::Side)
    );
    for x in ["1140", "1135"] {
        reject("1230.0", x, Error::Crossed)
    }
    let b = registry(BtcUsdc);
    let s = edit(&b, 0, "1183.31", "1230.13").unwrap();
    assert_eq!(s.history().next().unwrap().mark_e8, 123_013_000_000);
}
#[test]
fn chain_liquidity() {
    reject("1140.0", "null", Error::Side);
    let b = registry(BtcUsdc);
    let s = edit(
        &b,
        0,
        r#"1140.0,"best_bid_amount":7.21,"bid_iv":45.58"#,
        r#"null,"best_bid_amount":0,"bid_iv":null"#,
    )
    .unwrap();
    let q = s.history().next().unwrap();
    assert!(q.bid.is_none() && q.ask.is_some());
    let s = edit(&b, 0, "45.58", "null").unwrap();
    assert_eq!(
        s.history().next().unwrap().bid.as_ref().unwrap().iv_pct_e8,
        None
    );
}
#[test]
fn chain_zero() {
    let b = registry(BtcUsdc);
    let from = r#"1140.0,"best_bid_amount":7.21,"bid_iv":45.58"#;
    let s = edit(&b, 0, from, r#"0.0,"best_bid_amount":0.0,"bid_iv":0.0"#).unwrap();
    assert!(s.history().next().unwrap().bid.is_none());
    reject("1140.0", "0.0", Error::Side);
    reject(from, r#"0,"best_bid_amount":0,"bid_iv":1"#, Error::Side);
    assert_eq!(
        edit(&b, 0, "1183.31", "0.0")
            .unwrap()
            .history()
            .next()
            .unwrap()
            .mark_e8,
        0
    );
}
#[test]
fn chain_numbers() {
    for x in ["1e-9", "-1", "\"1183.31\"", "92233720368.54775808"] {
        reject("1183.31", x, Error::Number)
    }
    for x in [
        "48874.57",
        "0.35",
        "15.04",
        "49.44",
        "0.00020762",
        "11.37172",
    ] {
        reject(x, "-1", Error::Number)
    }
    reject("0.71117", "-0.1", Error::Greeks);
    reject("0.71117", "1.01", Error::Greeks);
}
#[test]
fn chain_schema() {
    reject("false", "true", Error::Schema);
    reject("\"rho\":1.55691", "\"x\":1", Error::Schema);
    reject("\"id\":752933", "\"id\":752933,\"error\":{}", Error::Schema);
    reject(
        "\"mark_iv\":49.44",
        "\"mark_iv\":1,\"mark_iv\":2",
        Error::Schema,
    );
    reject("open", &"x".repeat(65536), Error::Capacity);
}
#[test]
fn chain_clock() {
    reject("1798644190380", "1798644190938", Error::Clock);
    reject("1798644190380", "1798640322999", Error::Clock);
    reject("1798644190937175", "1798644191259114", Error::Clock);
    reject("1798644190380", "18446744073709551615", Error::Clock);
    let (f, a, t) = sample(0);
    assert_eq!(
        Chain::build(&registry(f), f, &a, t - 1, WIDE),
        Err(Error::Clock)
    );
}
#[test]
fn chain_age() {
    let (f, a, t) = sample(0);
    let b = registry(f);
    let age = t - 1_798_644_190_380_000_000;
    assert_eq!(
        Chain::build(
            &b,
            f,
            &a,
            t,
            Limits {
                age_ns: age,
                ..WIDE
            }
        ),
        Err(Error::Stale)
    );
    let l = Limits {
        age_ns: age + 1,
        ..WIDE
    };
    let s = Chain::build(&b, f, &a, t, l).unwrap();
    assert_eq!(s.as_of_ns(), t);
    assert_eq!(s.check(t - 1, WIDE), Err(Error::Clock));
    assert_eq!(s.check(t + 1, l), Err(Error::Stale));
}
#[test]
fn chain_span() {
    for (n, span_ns) in [(0, 26_151_000_000), (1, 15_535_665_246)] {
        let (f, a, t) = sample(n);
        let b = registry(f);
        let s = Chain::build(&b, f, &a, t, LIMITS).unwrap();
        assert_eq!(s.span_ns(), span_ns);
        assert_eq!(s.check(t, Limits { span_ns, ..WIDE }), Err(Error::Span));
        assert!(
            s.check(
                t,
                Limits {
                    span_ns: span_ns + 1,
                    ..WIDE
                }
            )
            .is_ok()
        );
    }
}
#[test]
fn chain_expiry() {
    let (f, a, t) = sample(3);
    let b = registry(f);
    let s = Chain::build(&b, f, &a, t, LIMITS).unwrap();
    let expiry = s.history().next().unwrap().contract.key.expiry_ns;
    assert!(s.check(expiry - 1, WIDE).is_ok());
    assert_eq!(s.check(expiry, WIDE), Err(Error::Expired));
    assert_eq!(Chain::build(&b, f, &a, expiry, WIDE), Err(Error::Expired));
    assert_eq!(s.history().len(), 4);
}
