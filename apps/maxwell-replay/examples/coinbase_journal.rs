use maxwell_core::{FeedId, SessionId, StreamId};
use maxwell_replay::coinbase::Journal;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let [_, mode, path] = &args[..] else {
        return Err("expected record|replay FILE".into());
    };
    let journal = Journal {
        feed: FeedId::new(StreamId::new(7), SessionId::new(42)),
        recording_id: 1,
    };
    let book = match mode.as_str() {
        "record" => {
            let rows = include_str!("../tests/data/btc-l2.jsonl").lines();
            journal.record(path, (1_798_286_400_000_000_100u64..).zip(rows))?
        }
        "replay" => journal.replay(path)?,
        _ => return Err("expected record|replay FILE".into()),
    };
    println!("OFFLINE BTC-USD {book:?}");
    Ok(())
}
