use maxwell_coinbase::{Product, dated, options::*, perp::Perp};
const NOW: u64 = 1_798_640_323_000_000_000;
const EXP: u64 = 1_798_790_400_000_000_000;
const BTC: &str = "BTC_USDC-1JAN27-48000-C";
fn data() -> Vec<&'static [u8]> {
    include_str!("data/options.jsonl")
        .lines()
        .map(str::as_bytes)
        .collect()
}
fn usdc() -> &'static str {
    include_str!("data/options.jsonl").lines().next().unwrap()
}
fn registry() -> Registry<'static> {
    Registry::load(NOW, &data()).unwrap()
}
fn reject(from: &str, to: &str, why: Error) {
    let bad = usdc().replacen(from, to, 1);
    assert_ne!(bad, usdc());
    assert_eq!(
        Registry::load(NOW, &[data()[1], bad.as_bytes()]).unwrap_err(),
        why,
        "{from} -> {to}"
    );
}
#[test]
fn options_replay() {
    let r = registry();
    let mut inputs = data();
    inputs.reverse();
    let other = Registry::load(NOW, &inputs).unwrap();
    assert!(r.history().eq(other.history()));
    assert_eq!(r.history().len(), 20);
    for pair in r.history().collect::<Vec<_>>().chunks_exact(2) {
        let (a, b) = (pair[0], pair[1]);
        assert_eq!(a.key.right, Right::Call);
        assert_eq!(
            b.key,
            Key {
                right: Right::Put,
                ..a.key
            }
        );
        assert_eq!(r.at(a.name, a.id, NOW), Ok(a));
    }
}
#[test]
fn options_units() {
    let r = registry();
    let c = r.at(BTC, 752933, NOW).unwrap();
    let i = r.at("BTC-1JAN27-48000-C", 749804, NOW).unwrap();
    assert_eq!(
        c.key,
        Key {
            family: Family::BtcUsdc,
            expiry_ns: EXP,
            strike_e8: 4_800_000_000_000,
            right: Right::Call
        }
    );
    assert_eq!(
        i.key,
        Key {
            family: Family::BtcInverse,
            ..c.key
        }
    );
    assert_eq!(
        (c.strike_currency, c.premium_currency, c.settlement),
        ("USDC", "USDC", "USDC")
    );
    assert_eq!(
        (i.strike_currency, i.premium_currency, i.settlement),
        ("USD", "BTC", "BTC")
    );
    let sol = r.at("SOL_USDC-1JAN27-60-P", 753150, NOW).unwrap();
    assert_eq!(
        (sol.multiplier_e8, sol.min_amount_e8, sol.step_e8),
        (1_000_000_000, 1_000_000_000, None)
    );
    assert_eq!((c.multiplier_e8, c.min_amount_e8), (100_000_000, 1_000_000));
}
#[test]
fn options_ticks() {
    for c in registry().history() {
        if let Some((above, next)) = c.step_e8 {
            assert_eq!(c.premium_tick_e8(above), c.tick_e8);
            assert_eq!(c.premium_tick_e8(above + 1), next);
        }
    }
    for (a, b) in [
        ("contract_size\":10", "contract_size\":1"),
        ("min_trade_amount\":0.01", "min_trade_amount\":1"),
        ("above_price\":3000", "above_price\":30"),
        ("tick_size\":20", "tick_size\":2"),
        ("tick_size\":5", "tick_size\":1"),
    ] {
        reject(a, b, Error::Terms);
    }
}
#[test]
fn options_expiry() {
    let r = registry();
    assert_eq!(r.at(BTC, 752933, NOW - 1), Err(Error::Clock));
    assert_eq!(r.at(BTC, 752933, EXP - 1).unwrap().key.expiry_ns, EXP);
    assert_eq!(r.at(BTC, 752933, EXP), Err(Error::Expiry));
    assert!(r.at("BTC_USDC-29JAN27-48000-C", 740632, EXP).is_ok());
    assert_eq!(r.history().len(), 20);
    assert_eq!(Registry::load(EXP, &data()).unwrap_err(), Error::Expiry);
    reject("1798790400000", "1798790400001", Error::Expiry);
    reject("1798790400000", "1798876800000", Error::Identity);
}
#[test]
fn options_clocks() {
    let c = registry();
    let q = c.at(BTC, 752933, NOW).unwrap();
    assert_eq!((q.sent_ns, q.received_ns), (1_798_640_322_636_387_000, NOW));
    reject("1798640322636387", "1798640323000001", Error::Clock);
    reject("1797494414000", "1798640322637", Error::Clock);
    reject("1798790400000", "18446744073709551615", Error::Clock);
}
#[test]
fn options_identity() {
    for (a, b) in [
        ("1JAN27", "01JAN27"),
        ("-C\"", "-P\""),
        ("call", "put"),
        ("btc_usdc", "btc_usd"),
        ("linear", "reversed"),
        ("crypto", "equity"),
        ("\"option\"", "\"future\""),
        ("752933", "0"),
        ("quote_currency\":\"USDC", "quote_currency\":\"BTC"),
        ("counter_currency\":\"USDC", "counter_currency\":\"USD"),
        (
            "settlement_currency\":\"USDC",
            "settlement_currency\":\"USD",
        ),
        ("48000-C", "48001-C"),
    ] {
        reject(a, b, Error::Identity);
    }
    reject("\"open\"", "\"closed\"", Error::Inactive);
    reject("is_active\":true", "is_active\":false", Error::Inactive);
}
#[test]
fn options_decimal() {
    for x in [
        "0",
        "-1",
        "1e-9",
        "48000.000000001",
        "92233720368.54775808",
        "\"48000\"",
    ] {
        reject("strike\":48000", &format!("strike\":{x}"), Error::Decimal);
    }
    let raw = usdc()
        .replacen("strike\":48000", "strike\":4.800025e4", 1)
        .replacen("48000-C", "48000d25-C", 1);
    let r = Registry::load(NOW, &[raw.as_bytes()]).unwrap();
    assert_eq!(
        r.at("BTC_USDC-1JAN27-48000d25-C", 752933, NOW)
            .unwrap()
            .key
            .strike_e8,
        4_800_025_000_000
    );
}
#[test]
fn options_conflicts() {
    let raw = data()[0];
    assert_eq!(
        Registry::load(NOW, &[raw, raw]).unwrap_err(),
        Error::Duplicate
    );
    reject("752934", "752933", Error::Duplicate);
    let r = registry();
    assert_eq!(r.at(BTC, 752934, NOW), Err(Error::Identity));
    assert_eq!(r.at("BTC", 752933, NOW), Err(Error::Unknown));
}
#[test]
fn options_schema() {
    for (a, b) in [
        ("testnet\":false", "testnet\":true"),
        ("\"id\":1", "\"id\":2"),
        ("\"id\":1", "\"id\":1,\"error\":{}"),
        ("\"strike\":48000,", ""),
        ("\"strike\":48000", "\"strike\":48000,\"strike\":48000"),
    ] {
        reject(a, b, Error::Schema);
    }
    assert_eq!(Registry::load(NOW, &[]).unwrap_err(), Error::Capacity);
    assert_eq!(
        Registry::load(NOW, &[data()[0]; 4]).unwrap_err(),
        Error::Capacity
    );
    assert_eq!(
        Registry::load(NOW, &[&vec![0; MAX_BYTES + 1]]).unwrap_err(),
        Error::Capacity
    );
}
#[test]
fn options_scope() {
    let other = usdc()
        .replace("BTC", "AVAX")
        .replace("ETH", "XRP")
        .replace("SOL", "TRX");
    let r = Registry::load(NOW, &[other.as_bytes(), data()[1]]).unwrap();
    assert_eq!((r.skipped(), r.history().len()), (12, 4));
    assert_eq!(
        Registry::load(NOW, &[other.as_bytes()]).unwrap_err(),
        Error::Empty
    );
    reject(
        "base_currency\":\"BTC",
        "base_currency\":\"XRP",
        Error::Identity,
    );
}
#[test]
fn options_isolation() {
    for c in registry().history() {
        assert!(c.name.parse::<Product>().is_err());
        assert!(c.name.parse::<Perp>().is_err());
    }
    assert!(dated::Contract::parse(data()[0]).is_err());
    reject(BTC, "BTC-USD", Error::Identity);
    reject(BTC, "BTC_USDC-PERPETUAL", Error::Identity);
}
