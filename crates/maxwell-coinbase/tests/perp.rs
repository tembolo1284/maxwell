use maxwell_coinbase::{Product, dated::Contract, perp::*};
const S: u64 = 1_798_574_446_918_000_000;
const R: u64 = S + 82_000_000;
const A: Ages = Ages {
    mark_ns: 1_000_000_000,
    index_ns: 1_000_000_000,
    funding_ns: 1_000_000_000,
};
fn row(i: usize) -> &'static str {
    include_str!("data/perp.jsonl").lines().nth(i).unwrap()
}
fn changed(from: &str, to: &str) -> Result<Observation, Error> {
    let s = row(0).replacen(from, to, 1);
    assert_ne!(s, row(0));
    Perp::Btc.observe(s.as_bytes(), R, R, A)
}
#[test]
fn perp_projection() {
    for (i, p, m, x, f) in [
        (0, Perp::Btc, 4784735000000, 4783554000000, 0),
        (1, Perp::Eth, 153076000000, 153020000000, 116000000),
        (2, Perp::Sol, 5896130000, 5895030000, 0),
    ] {
        let read = || p.observe(row(i).as_bytes(), R, R, A).unwrap();
        let o = read();
        assert_eq!(read(), o);
        assert_eq!(
            (o.instrument, o.mark_e8, o.index_e8, o.funding.rate_e12),
            (p, m, x, f)
        );
        assert_eq!(o.source_ns, o.funding.effective_ns);
    }
    assert_eq!(Funding::BASIS_NS, 28_800_000_000_000);
}
#[test]
fn perp_separation() {
    for i in 0..3 {
        let o = [Perp::Btc, Perp::Eth, Perp::Sol][i];
        assert_eq!(o.id().parse::<Perp>(), Ok(o));
        assert!(o.id().parse::<Product>().is_err());
        assert!(Contract::parse(row(i).as_bytes()).is_err());
    }
    assert_eq!(
        Perp::Eth.observe(row(0).as_bytes(), R, R, A),
        Err(Error::Identity)
    );
    for id in [
        "BTC-USD",
        "BIP-20DEC30-CDE",
        "BTC-PERPETUAL",
        "BTC_USDC-25DEC26-50000-C",
    ] {
        assert!(id.parse::<Perp>().is_err());
        assert_eq!(changed(Perp::Btc.id(), id), Err(Error::Identity));
    }
}
#[test]
fn perp_numbers() {
    for (s, n) in [
        ("-1.23e-6", -1230000),
        ("1E-12", 1),
        ("100e-14", 1),
        ("-0.05", -50000000000),
        ("0.05", 50000000000),
    ] {
        assert_eq!(changed("0.0", s).unwrap().funding.rate_e12, n);
    }
    for bad in [
        "1e-13",
        "0.050000000001",
        "-0.051",
        "true",
        "null",
        "\"0\"",
        "1e200",
    ] {
        assert!(changed("0.0", bad).is_err(), "{bad}");
    }
    for bad in [
        "0",
        "-1",
        "1.000000001",
        "92233720368.54775808",
        "1e80",
        "NaN",
    ] {
        assert!(changed("47847.35", bad).is_err());
        assert!(changed("47835.54", bad).is_err());
    }
}
#[test]
fn perp_complete() {
    for key in [
        "current_funding",
        "mark_price",
        "index_price",
        "timestamp",
        "instrument_name",
        "state",
        "testnet",
    ] {
        assert!(changed(key, "last_price").is_err());
    }
    assert!(changed("47847.35", "47847.35,\"mark_price\":1").is_err());
    assert!(changed("false", "false,\"error\":{}").is_err());
    assert!(changed("false", "true").is_err());
    assert!(changed("\"id\":1", "\"id\":2").is_err());
    assert_eq!(changed("open", "closed"), Err(Error::Closed));
    assert_eq!(
        Perp::Btc.observe(&vec![0; 65537], R, R, A),
        Err(Error::Capacity)
    );
}
#[test]
fn perp_clocks() {
    for t in ["0", "1798574447001", "18446744073709551615"] {
        assert_eq!(changed("1798574446918", t), Err(Error::Clock));
    }
    assert_eq!(
        Perp::Btc.observe(row(0).as_bytes(), R, R - 1, A),
        Err(Error::Clock)
    );
}
#[test]
fn perp_age() {
    let raw = row(0).as_bytes();
    let o = Perp::Btc.observe(raw, R, R, A).unwrap();
    assert_eq!((o.source_ns, o.received_ns), (S, R));
    let d = R - S + 1;
    for (a, e) in [
        (Ages { mark_ns: d, ..A }, Error::StaleMark),
        (Ages { index_ns: d, ..A }, Error::StaleIndex),
        (Ages { funding_ns: d, ..A }, Error::StaleFunding),
    ] {
        assert_eq!(o.check(R, a), Ok(()));
        assert_eq!(o.check(R + 1, a), Err(e));
        assert!(Perp::Btc.observe(raw, R + 1, R + 1, a).is_err());
    }
}
