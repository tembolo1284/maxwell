use super::{Error, Frame, Product};
use maxwell_core::{
    ExchangeTimestamp, FeedId, Price, PriceLevelUpdated, Quantity, SequenceNumber, Side,
};
use serde::Deserialize;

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

pub(super) fn decode(feed: FeedId, product: Product, raw: &[u8]) -> Result<Frame, Error> {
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
            let cents = i64::try_from(atoms(row.price_level, Product::PRICE_DECIMALS)?)
                .map_err(|_| Error::Decimal)?;
            if cents == 0 {
                return Err(Error::Decimal);
            }
            changes.push((
                time(row.event_time)?,
                PriceLevelUpdated {
                    price: Price::new(cents),
                    quantity: Quantity::new(atoms(row.new_quantity, Product::SIZE_DECIMALS)?),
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

pub(super) fn ack(feed: FeedId, product: Product, raw: &[u8]) -> Result<Frame, Error> {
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
