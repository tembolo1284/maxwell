use maxwell_coinbase::{
    Product,
    dated::{Contract, Error, Strip},
};
const SEEN: u64 = 1_798_560_761_592_219_016;
const JAN: u64 = 1_801_238_400_000_000_000;
const FEB: u64 = 1_803_657_600_000_000_000;
const MAR: u64 = 1_805_990_400_000_000_000;
fn row(i: usize) -> &'static [u8] {
    include_str!("data/cde.jsonl")
        .lines()
        .nth(i)
        .unwrap()
        .as_bytes()
}
fn reject(from: &str, to: &str) {
    let s = std::str::from_utf8(row(0)).unwrap();
    let bad = s.replacen(from, to, 1);
    assert_ne!(s, bad);
    assert!(Contract::parse(bad.as_bytes()).is_err(), "{bad}");
}
#[test]
fn three_strips() {
    for (i, root, m, t) in [
        (0, "BTC", 1_000_000, 500_000_000),
        (3, "ETH", 10_000_000, 50_000_000),
        (6, "SOL", 500_000_000, 1_000_000),
    ] {
        let mut s = Strip::<()>::new(SEEN, [row(i + 2), row(i), row(i + 1)]).unwrap();
        for (at, end) in [(SEEN, JAN), (JAN, FEB), (FEB, MAR)] {
            let c = s.advance(at).unwrap().unwrap();
            assert_eq!((c.underlying(), c.expiry_ns(), c.tick_e8()), (root, end, t));
            assert_eq!(c.underlying_e8(3), Ok(3 * m));
            assert_eq!(c.underlying_e8(u64::MAX), Err(Error::Overflow));
            assert!(c.id().parse::<Product>().is_err());
        }
        assert_eq!(s.advance(MAR), Ok(None));
        assert_eq!(s.history()[0].expiry_ns(), JAN);
    }
}
#[test]
fn exact_roll() {
    let mut s = Strip::new(SEEN, [row(0), row(1), row(2)]).unwrap();
    let jan = "BIT-29JAN27-CDE";
    assert!(s.bind(jan, ("bid", 42)).is_err());
    assert_eq!(s.advance(SEEN - 1), Err(Error::Clock));
    s.advance(SEEN).unwrap();
    s.bind(jan, ("bid", 42)).unwrap();
    assert_eq!(s.advance(JAN - 1).unwrap().unwrap().id(), jan);
    assert_eq!(s.state(), Some(&("bid", 42)));
    let feb = "BIT-26FEB27-CDE";
    assert_eq!(s.advance(JAN).unwrap().unwrap().id(), feb);
    assert_eq!(s.state(), None);
    assert_eq!(s.bind(jan, ("late", 43)), Err(Error::Identity));
    s.bind(feb, ("ask", 0)).unwrap();
    assert_eq!(s.advance(JAN - 1), Err(Error::Clock));
    assert_eq!(s.state(), None);
    s.advance(JAN).unwrap();
    s.bind(feb, ("ask", 1)).unwrap();
    assert_eq!(s.advance(MAR), Ok(None));
    assert_eq!(s.state(), None);
}
#[test]
fn duplicate_and_conflict() {
    assert!(matches!(
        Strip::<()>::new(SEEN, [row(1), row(0), row(1)]),
        Err(Error::Duplicate)
    ));
    assert!(matches!(
        Strip::<()>::new(SEEN, [row(0), row(4), row(2)]),
        Err(Error::Mixed)
    ));
    reject("29JAN27", "26FEB27");
    reject("16:00:00", "16:00:01");
    reject("2027-01\"", "2027-02\"");
    reject("\"BTC\"", "\"ETH\"");
    reject("\"USD\"", "\"USDC\"");
    reject("\"cde\"", "\"intx\"");
    reject("\"alias\":\"\"", "\"alias\":\"BTC-USD\"");
}
#[test]
fn closed_family() {
    assert!(Contract::parse(row(9)).is_err());
    assert!(Product::BtcUsd.check_metadata(row(0)).is_err());
    reject("FUTURE", "SPOT");
    reject("false", "true");
    reject("FCM", "INTX");
    reject("\"alias_to\":[]", "\"alias_to\":[\"BTC-USD\"]");
    reject("EXPIRING", "PERPETUAL");
    reject("BIT-29JAN27-CDE", "BTC-USD");
    reject(
        "\"funding_interval\":null",
        "\"funding_interval\":\"3600s\"",
    );
    reject("\"funding_interval\":null,", "");
    reject("\"funding_rate\":\"\"", "\"funding_rate\":\"0\"");
    reject("\"contract_root_unit\":\"BTC\",", "");
    reject(
        "\"contract_code\":\"BIT\"",
        "\"contract_code\":\"BIT\",\"contract_code\":\"BIT\"",
    );
    assert_eq!(Contract::parse(&[0; 65537]), Err(Error::Capacity));
    assert!(Contract::parse(b"[]").is_err());
}
#[test]
fn late_message_and_replay() {
    let mut s = Strip::new(SEEN, [row(0), row(1), row(2)]).unwrap();
    s.advance(SEEN).unwrap();
    s.bind("BIT-29JAN27-CDE", 21).unwrap();
    s.advance(FEB).unwrap();
    assert_eq!(s.state(), None);
    s.bind("BIT-25MAR27-CDE", 0).unwrap();
    assert!(s.bind("BIT-29JAN27-CDE", 22).is_err());
    assert_eq!(s.state(), Some(&0));
    let mut replay = Strip::<()>::new(SEEN, [row(2), row(1), row(0)]).unwrap();
    assert_eq!(
        replay.advance(JAN - 1).unwrap().unwrap().id(),
        "BIT-29JAN27-CDE"
    );
}
#[test]
fn precise_units() {
    for x in [
        "",
        "0",
        "5.",
        "-5",
        "5e0",
        "5.000000001",
        "184467440737.09551616",
        "0.01",
    ] {
        reject(
            "\"price_increment\":\"5\"",
            &format!("\"price_increment\":\"{x}\""),
        );
    }
    reject("\"base_increment\":\"1\"", "\"base_increment\":\"0.5\"");
    reject("\"contract_size\":\"0.01\"", "\"contract_size\":\"1\"");
}
