use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::{Instant, timeout_at};
use trading_bot::alpaca::Client;
use trading_bot::alpaca_stream::{self, StreamCommand, StreamConfig, StreamEvent};
use trading_bot::alpaca_wire::MarketEvent;
use trading_bot::msg::{Symbol, Upstream};
use trading_bot::session::Schedule;

struct Seen {
    live: bool,
    subscribed: Vec<Symbol>,
    rejected: Option<(u16, String)>,
    top_of_book: usize,
    trades: usize,
    bars: usize,
    statuses: usize,
}

/// Alpaca allows one stream connection per account, so each check opens one, uses it, and closes it.
async fn watch(feed: &str, symbol: &str, for_how_long: Duration) -> Seen {
    dotenvy::dotenv().ok();
    let config = StreamConfig::from_env(feed).expect("Alpaca keys must be set in .env");
    let (commands, command_rx) = mpsc::channel(4);
    let (event_tx, mut events) = mpsc::channel(4096);
    let task = tokio::spawn(alpaca_stream::run(config, command_rx, event_tx));
    commands.send(StreamCommand::Subscribe(vec![Symbol::new(symbol).unwrap()])).await.unwrap();

    let mut seen = Seen { live: false, subscribed: vec![], rejected: None, top_of_book: 0, trades: 0, bars: 0, statuses: 0 };
    let until = Instant::now() + for_how_long;
    while let Ok(Some(event)) = timeout_at(until, events.recv()).await {
        match event {
            StreamEvent::Upstream(Upstream::Live) => seen.live = true,
            StreamEvent::Upstream(Upstream::AuthFailed) => panic!("Alpaca rejected the keys in .env"),
            StreamEvent::Upstream(_) => {}
            StreamEvent::Subscribed(symbols) => seen.subscribed = symbols,
            StreamEvent::Rejected { code, message, .. } => seen.rejected = Some((code, message)),
            StreamEvent::Batch(batch) => {
                for event in batch {
                    match event {
                        MarketEvent::TopOfBook(_) => seen.top_of_book += 1,
                        MarketEvent::Trade(_) => seen.trades += 1,
                        MarketEvent::Bar(_) => seen.bars += 1,
                        MarketEvent::Status(_) => seen.statuses += 1,
                    }
                }
            }
        }
    }
    drop(commands);
    let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    println!(
        "{feed}/{symbol}: live={} subscribed={:?} rejected={:?} top_of_book={} trades={} bars={} statuses={}",
        seen.live, seen.subscribed, seen.rejected, seen.top_of_book, seen.trades, seen.bars, seen.statuses
    );
    seen
}

#[tokio::test]
#[ignore = "connects to the real Alpaca stream; run with: cargo test --test live_alpaca_stream -- --ignored --nocapture"]
async fn real_alpaca_streams() {
    let test_stream = watch("test", "FAKEPACA", Duration::from_secs(20)).await;
    assert!(test_stream.live);
    assert_eq!(test_stream.subscribed, vec![Symbol::new("FAKEPACA").unwrap()]);
    assert!(test_stream.top_of_book + test_stream.trades > 0, "the test stream sends data at any time of day");

    dotenvy::dotenv().ok();
    let trading = Client::trading_from_env().unwrap();
    let clock = trading.get_clock().await.unwrap();
    let today = clock.timestamp.date_naive();
    let calendar = trading.get_calendar(today, today + chrono::Days::new(7)).await.unwrap();
    let session = Schedule::from_calendar(&calendar).unwrap().session_at(clock.timestamp);
    println!("clock: open={} session={session:?}", clock.is_open);

    let iex = watch("iex", "AAPL", Duration::from_secs(70)).await;
    assert!(iex.live);
    assert!(iex.rejected.is_none(), "the IEX feed accepted our channels, including statuses");
    if clock.is_open {
        assert!(iex.top_of_book > 0 && iex.bars > 0, "AAPL trades on IEX during market hours");
    }
}
