//! Closed list of USD spot products. No alias or currency inference.
use crate::{Error, wire};
use serde::Deserialize;

#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum Product {
    BtcUsd,
    EthUsd,
    SolUsd,
}

impl Product {
    pub const ALL: [Self; 3] = [Self::BtcUsd, Self::EthUsd, Self::SolUsd];
    pub const PRICE_DECIMALS: usize = 2;
    pub const SIZE_DECIMALS: usize = 8;

    pub const fn id(self) -> &'static str {
        match self {
            Self::BtcUsd => "BTC-USD",
            Self::EthUsd => "ETH-USD",
            Self::SolUsd => "SOL-USD",
        }
    }
    /// Stream 8 remains reserved for BTC journal v1.
    pub const fn monitor_stream(self) -> u32 {
        match self {
            Self::BtcUsd => 9,
            Self::EthUsd => 10,
            Self::SolUsd => 11,
        }
    }

    /// Validate one public product response against the pinned wire units.
    pub fn check_metadata(self, raw: &[u8]) -> Result<(), Error> {
        #[derive(Deserialize)]
        struct Spec<'a> {
            product_id: &'a str,
            product_type: &'a str,
            base_currency_id: &'a str,
            quote_currency_id: &'a str,
            alias: &'a str,
            price_increment: &'a str,
            quote_increment: &'a str,
            base_increment: &'a str,
            #[serde(flatten)]
            _extra: serde::de::IgnoredAny,
        }
        if raw.len() > 65536 {
            return Err(Error::Capacity);
        }
        let s: Spec<'_> = serde_json::from_slice(raw).map_err(|_| Error::Schema)?;
        if s.product_id != self.id()
            || s.product_type != "SPOT"
            || !s.alias.is_empty()
            || s.quote_currency_id != "USD"
            || self.id().strip_suffix("-USD") != Some(s.base_currency_id)
        {
            return Err(Error::Stream);
        }
        if wire::atoms(s.price_increment, Self::PRICE_DECIMALS)? != 1
            || wire::atoms(s.quote_increment, Self::PRICE_DECIMALS)? != 1
            || wire::atoms(s.base_increment, Self::SIZE_DECIMALS)? != 1
        {
            return Err(Error::Decimal);
        }
        Ok(())
    }
}

impl std::str::FromStr for Product {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|p| p.id() == s)
            .ok_or("expected BTC-USD, ETH-USD or SOL-USD")
    }
}
