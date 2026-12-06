use chrono::{DateTime, Utc};
use trading_bot::alpaca::{Client, Feed};

fn client() -> Client {
    dotenvy::dotenv().ok();
    Client::from_env().expect("Alpaca keys must be set in .env")
}

fn utc(s: &str) -> DateTime<Utc> {
    s.parse().unwrap()
}

#[tokio::test]
#[ignore = "calls the real Alpaca API; run with: cargo test -- --ignored"]
async fn downloads_one_regular_session_of_iex_bars() {
    let bars = client()
        .get_bars(Feed::Iex, "AAPL", utc("2024-06-03T13:30:00Z"), utc("2024-06-03T20:00:00Z"))
        .await
        .unwrap();
    assert!(bars.len() > 200 && bars.len() <= 390, "got {} bars", bars.len());
}

#[tokio::test]
#[ignore = "calls the real Alpaca API; run with: cargo test -- --ignored"]
async fn follows_pagination_across_a_month_of_sip_bars() {
    let bars = client()
        .get_bars(Feed::Sip, "AAPL", utc("2024-06-01T04:00:00Z"), utc("2024-07-01T04:00:00Z"))
        .await
        .unwrap();
    assert!(bars.len() > 10_000, "expected more than one page, got {} bars", bars.len());
    assert!(bars.windows(2).all(|pair| pair[0].ts < pair[1].ts));
}
