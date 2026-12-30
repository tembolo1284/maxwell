#[path = "../fixtures/chain.rs"]
mod data;
use data::*;
use maxwell_coinbase::chain::Chain;
fn main() {
    for n in 0..SETS.len() {
        let (f, mut frames, now) = sample(n);
        let book = registry(f);
        let s = Chain::build(&book, f, &frames, now, LIMITS).unwrap();
        frames.reverse();
        assert_eq!(s, Chain::build(&book, f, &frames, now, LIMITS).unwrap());
        println!(
            "CHAIN {f:?} rows={} as_of_ns={} span_ns={}",
            s.history().len(),
            s.as_of_ns(),
            s.span_ns()
        );
        for q in s.history() {
            let (b, a, g) = (q.bid.as_ref().unwrap(), q.ask.as_ref().unwrap(), &q.greeks);
            println!(
                "{} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {} {}",
                q.contract.name,
                q.contract.id,
                q.source_ns,
                q.sent_ns,
                q.received_ns,
                b.price_e8,
                b.amount_e8,
                b.iv_pct_e8.unwrap(),
                a.price_e8,
                a.amount_e8,
                a.iv_pct_e8.unwrap(),
                q.mark_e8,
                q.mark_iv_pct_e8,
                q.index_e8,
                q.underlying_e8,
                q.open_interest_e8,
                q.volume_24h_e8,
                g.delta_e8,
                g.gamma_e8,
                g.vega_e8,
                g.theta_e8,
                g.rho_e8
            );
        }
    }
}
