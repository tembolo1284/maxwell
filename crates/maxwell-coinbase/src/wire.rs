use super::{Error, Frame, Product};
use maxwell_core::{
    ExchangeTimestamp, FeedId, Price, PriceLevelUpdated, Quantity, SequenceNumber, Side,
};
use serde::Deserialize;
use serde_json::value::RawValue;

// Flatten permits venue extensions and makes Serde require objects, not positional arrays.
#[derive(Deserialize)]
struct Message<'a> {
    channel: &'a str,
    sequence_num: u64,
    timestamp: &'a str,
    #[serde(borrow)]
    events: Vec<Event<'a>>,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
struct Event<'a> {
    r#type: &'a str,
    product_id: &'a str,
    #[serde(borrow)]
    updates: Vec<Row<'a>>,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
struct Row<'a> {
    side: &'a str,
    event_time: &'a str,
    price_level: &'a str,
    new_quantity: &'a str,
    #[serde(flatten)]
    _extra: serde::de::IgnoredAny,
}

// Raw JSON number tokens preserve exponents and avoid binary rounding.
pub(super) fn exact(raw: &RawValue, dp: i32) -> Result<i64, Error> {
    let text = raw.get();
    if text.len() > 64 {
        return Err(Error::Decimal);
    }
    let (negative, s) = text.strip_prefix('-').map_or((false, text), |s| (true, s));
    let (m, e) = match s.split_once(['e', 'E']) {
        None => (s, 0),
        Some((m, e)) => (m, e.parse::<i8>().map_err(|_| Error::Decimal)?),
    };
    let scale = dp + i32::from(e);
    let mut n = atoms(m, scale.max(0) as usize).map_err(|_| Error::Decimal)?;
    if scale < 0 && n != 0 {
        let divisor = 10u64
            .checked_pow(scale.unsigned_abs())
            .ok_or(Error::Decimal)?;
        if !n.is_multiple_of(divisor) {
            return Err(Error::Decimal);
        }
        n /= divisor;
    }
    let value = i64::try_from(n).map_err(|_| Error::Decimal)?;
    Ok(if negative { -value } else { value })
}

pub(super) fn atoms(text: &str, scale: usize) -> Result<u64, Error> {
    let (whole, fraction) = match text.split_once('.') {
        Some((_, "")) => return Err(Error::Decimal),
        Some((w, f)) => (w, f.trim_end_matches('0')),
        None => (text, ""),
    };
    if whole.is_empty() || fraction.len() > scale || text.len() > 64 {
        return Err(Error::Decimal);
    }
    let mut n = 0u64;
    for d in whole
        .bytes()
        .chain(fraction.bytes())
        .chain(std::iter::repeat_n(b'0', scale - fraction.len()))
    {
        if !d.is_ascii_digit() {
            return Err(Error::Decimal);
        }
        n = n
            .checked_mul(10)
            .and_then(|v| v.checked_add(u64::from(d - b'0')))
            .ok_or(Error::Decimal)?;
    }
    Ok(n)
}

pub(super) fn time(text: &str) -> Result<ExchangeTimestamp, Error> {
    if !text.ends_with('Z') || text.len() > 30 || text.as_bytes().get(10) != Some(&b'T') {
        return Err(Error::Time);
    }
    let dt = chrono::DateTime::parse_from_rfc3339(text).map_err(|_| Error::Time)?;
    if dt.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err(Error::Time);
    }
    let ns = dt.timestamp_nanos_opt().ok_or(Error::Time)?;
    Ok(ExchangeTimestamp::new(
        ns.try_into().map_err(|_| Error::Time)?,
    ))
}

/// Zero size is a removal and still requires an aligned price.
fn level<const DP: usize>(
    p: &str,
    q: &str,
    tick: u64,
    step: u64,
) -> Result<(Price, Quantity), Error> {
    let price = atoms(p, DP)?;
    let size = atoms(q, Product::SIZE_DECIMALS)?;
    if price == 0
        || tick == 0
        || step == 0
        || !price.is_multiple_of(tick)
        || !size.is_multiple_of(step)
    {
        return Err(Error::Decimal);
    }
    Ok((
        Price::new(i64::try_from(price).map_err(|_| Error::Decimal)?),
        Quantity::new(size),
    ))
}

pub(super) fn decode<const DP: usize>(
    feed: FeedId,
    product: Product,
    raw: &[u8],
) -> Result<Frame<DP>, Error> {
    if raw.len() > 16 * 1024 * 1024 {
        return Err(Error::Capacity);
    }
    let msg: Message<'_> = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
    if msg.channel != "l2_data" {
        return Err(Error::Stream);
    }
    let snapshot = msg.events.first().ok_or(Error::Schema)?.r#type == "snapshot";
    if snapshot && msg.events.len() != 1 {
        return Err(Error::Snapshot);
    }
    let (tick, step) = match DP {
        // Freeze the v1 grid independently of future spot specification changes.
        2 if product == Product::BtcUsd => (1, 1),
        Product::PRICE_DECIMALS => {
            let inc = product.increments();
            (inc.price_e8, inc.base_e8)
        }
        _ => return Err(Error::Decimal),
    };
    let mut changes = Vec::new();
    for event in msg.events {
        if event.product_id != product.id() {
            return Err(Error::Stream);
        }
        if (!snapshot && event.r#type != "update") || event.updates.is_empty() {
            return Err(Error::Schema);
        }
        if changes.len() + event.updates.len() > 200_000 {
            return Err(Error::Capacity);
        }
        for row in event.updates {
            let side = match row.side {
                "bid" => Side::Buy,
                "offer" => Side::Sell,
                _ => return Err(Error::Schema),
            };
            let (price, quantity) = level::<DP>(row.price_level, row.new_quantity, tick, step)?;
            changes.push((
                time(row.event_time)?,
                PriceLevelUpdated {
                    price,
                    quantity,
                    order_count: None,
                    side,
                },
            ));
        }
    }
    Ok(Frame {
        feed,
        product,
        sequence: SequenceNumber::new(msg.sequence_num),
        timestamp: time(msg.timestamp)?,
        snapshot,
        changes,
    })
}

pub(super) fn ack<const DP: usize>(
    feed: FeedId,
    product: Product,
    raw: &[u8],
) -> Result<Frame<DP>, Error> {
    type Extra = std::collections::BTreeMap<String, serde::de::IgnoredAny>;
    #[derive(Deserialize)]
    struct Ack {
        channel: String,
        timestamp: String,
        sequence_num: u64,
        events: [Event; 1],
        #[serde(flatten)]
        extra: Extra,
    }
    #[derive(Deserialize)]
    struct Event {
        subscriptions: Channels,
        #[serde(flatten)]
        extra: Extra,
    }
    #[derive(Deserialize)]
    struct Channels {
        level2: [String; 1],
        #[serde(flatten)]
        extra: Extra,
    }
    let a: Ack = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
    let [e] = a.events;
    if a.channel != "subscriptions"
        || e.subscriptions.level2[0] != product.id()
        || !a.extra.is_empty()
        || !e.extra.is_empty()
        || !e.subscriptions.extra.is_empty()
    {
        return Err(Error::Stream);
    }
    Ok(Frame {
        feed,
        product,
        sequence: SequenceNumber::new(a.sequence_num),
        timestamp: time(&a.timestamp)?,
        snapshot: false,
        changes: Vec::new(),
    })
}

#[cfg(test)]
mod precision {
    use super::*;

    #[test]
    fn fractional_grid_uses_all_eight_places() {
        let parse = |p| level::<8>(p, "0.00000001", 1, 1).map(|v| v.0.raw());
        assert_eq!(parse("0.00000001"), Ok(1));
        assert_eq!(parse("1.2345678900"), Ok(123_456_789));
        assert_eq!(parse("92233720368.54775807"), Ok(i64::MAX));
        for p in [
            "0",
            "-1",
            "1e-8",
            "1.234567891",
            "92233720368.54775808",
            "184467440737.09551616",
        ] {
            assert_eq!(parse(p), Err(Error::Decimal));
        }
    }
    #[test]
    fn tick_and_lot_are_independent() {
        let parse = |p, q| level::<8>(p, q, 25, 3);
        assert_eq!(
            parse("0.00000075", "0.00000006"),
            Ok((Price::new(75), Quantity::new(6)))
        );
        assert_eq!(parse("0.00000075", "0").unwrap().1.raw(), 0);
        assert_eq!(parse("0.00000076", "0"), Err(Error::Decimal));
        assert_eq!(parse("0.00000075", "0.00000005"), Err(Error::Decimal));
        for (tick, step) in [(0, 1), (1, 0)] {
            assert_eq!(level::<8>("1", "0", tick, step), Err(Error::Decimal));
        }
    }
}
