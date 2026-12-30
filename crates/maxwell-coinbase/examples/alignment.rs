#[path = "../fixtures/alignment.rs"]
mod data;
use data::*;
use maxwell_coinbase::watch::State;
fn main() -> Result<(), maxwell_coinbase::align::Error> {
    for i in 0..3 {
        let x = sample(i);
        let f =
            x.at.monthly(Some(x.spot), &mut strip(i), Some(x.quote), AGE)?;
        let p = x.perp()?;
        let State::Quote { bid, ask, .. } = f.spot.state else {
            unreachable!()
        };
        println!(
            "DEMO {} at_ns={} spot_e8={}/{} future={} future_e8={}/{} expiry_ns={} perp={} usd_per_usdc_e8={} mark_usd_e16={} index_usd_e16={} funding_e12={} source_spans_ns={}/{} receipt_spans_ns={}/{}",
            f.spot.product.id(),
            f.as_of_ns,
            bid.0.raw(),
            ask.0.raw(),
            f.leg.quote.id,
            f.leg.quote.bid_e8,
            f.leg.quote.ask_e8,
            f.leg.expiry_ns,
            p.leg.ticker.instrument.id(),
            p.leg.fx.usd_per_usdc_e8,
            p.leg.mark_usd_e16,
            p.leg.index_usd_e16,
            p.leg.ticker.funding.rate_e12,
            f.source_span_ns,
            p.source_span_ns,
            f.receipt_span_ns,
            p.receipt_span_ns
        );
    }
    Ok(())
}
