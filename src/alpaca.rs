use std::collections::HashMap;
use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveDate, NaiveTime, SecondsFormat, TimeDelta, Utc};
use reqwest::StatusCode;
use reqwest::header::HeaderMap;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tracing::warn;

const PAGE_LIMIT: u32 = 10_000;
const MAX_ATTEMPTS: u32 = 5;
const SIP_DELAY_MINUTES: i64 = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Feed {
    Iex,
    Sip,
}

impl Feed {
    pub fn as_str(self) -> &'static str {
        match self {
            Feed::Iex => "iex",
            Feed::Sip => "sip",
        }
    }

    pub fn clamp_end(self, end: DateTime<Utc>, now: DateTime<Utc>) -> DateTime<Utc> {
        let latest = match self {
            Feed::Iex => now,
            Feed::Sip => now - TimeDelta::minutes(SIP_DELAY_MINUTES),
        };
        end.min(latest)
    }
}

impl fmt::Display for Feed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Feed {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "iex" => Ok(Feed::Iex),
            "sip" => Ok(Feed::Sip),
            other => bail!("unknown feed '{other}', expected 'iex' or 'sip'"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Bar {
    #[serde(rename = "t")]
    pub ts: DateTime<Utc>,
    #[serde(rename = "o")]
    pub open: f64,
    #[serde(rename = "h")]
    pub high: f64,
    #[serde(rename = "l")]
    pub low: f64,
    #[serde(rename = "c")]
    pub close: f64,
    #[serde(rename = "v")]
    pub volume: u64,
    #[serde(rename = "n")]
    pub trade_count: u64,
    #[serde(rename = "vw")]
    pub vwap: f64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Clock {
    pub timestamp: DateTime<Utc>,
    pub is_open: bool,
    pub next_open: DateTime<Utc>,
    pub next_close: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct CalendarDay {
    pub date: NaiveDate,
    #[serde(with = "hh_colon_mm")]
    pub open: NaiveTime,
    #[serde(with = "hh_colon_mm")]
    pub close: NaiveTime,
    #[serde(with = "hhmm")]
    pub session_open: NaiveTime,
    #[serde(with = "hhmm")]
    pub session_close: NaiveTime,
}

mod hh_colon_mm {
    use chrono::NaiveTime;
    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NaiveTime, D::Error> {
        let text = String::deserialize(deserializer)?;
        NaiveTime::parse_from_str(&text, "%H:%M").map_err(serde::de::Error::custom)
    }
}

mod hhmm {
    use chrono::NaiveTime;
    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<NaiveTime, D::Error> {
        let text = String::deserialize(deserializer)?;
        NaiveTime::parse_from_str(&text, "%H%M").map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Deserialize)]
struct BarsPage {
    bars: Option<HashMap<String, Vec<Bar>>>,
    next_page_token: Option<String>,
}

pub struct Client {
    http: reqwest::Client,
    base_url: String,
    key_id: String,
    secret_key: String,
}

impl Client {
    pub fn new(base_url: &str, key_id: &str, secret_key: &str) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("building HTTP client")?;
        Ok(Self {
            http,
            base_url: base_url.trim_end_matches('/').to_string(),
            key_id: key_id.to_string(),
            secret_key: secret_key.to_string(),
        })
    }

    pub fn from_env() -> Result<Self> {
        Self::new(&env_var("APCA_DATA_URL")?, &env_var("APCA_API_KEY_ID")?, &env_var("APCA_API_SECRET_KEY")?)
    }

    pub fn trading_from_env() -> Result<Self> {
        Self::new(&env_var("APCA_API_BASE_URL")?, &env_var("APCA_API_KEY_ID")?, &env_var("APCA_API_SECRET_KEY")?)
    }

    pub async fn get_clock(&self) -> Result<Clock> {
        self.get_json("/v2/clock", &[]).await
    }

    pub async fn get_calendar(&self, start: NaiveDate, end: NaiveDate) -> Result<Vec<CalendarDay>> {
        let query = [("start", start.to_string()), ("end", end.to_string())];
        self.get_json("/v2/calendar", &query).await
    }

    pub async fn get_bars(
        &self,
        feed: Feed,
        symbol: &str,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Bar>> {
        self.bars(feed, symbol, start, Some(end)).await
    }

    /// Bars from `start` up to the latest Alpaca has (for SIP on the free plan: up to 15 minutes ago).
    pub async fn get_bars_since(&self, feed: Feed, symbol: &str, start: DateTime<Utc>) -> Result<Vec<Bar>> {
        self.bars(feed, symbol, start, None).await
    }

    async fn bars(&self, feed: Feed, symbol: &str, start: DateTime<Utc>, end: Option<DateTime<Utc>>) -> Result<Vec<Bar>> {
        let mut bars = Vec::new();
        let mut page_token: Option<String> = None;
        loop {
            let mut query = vec![
                ("symbols", symbol.to_string()),
                ("timeframe", "1Min".to_string()),
                ("start", start.to_rfc3339_opts(SecondsFormat::Secs, true)),
                ("feed", feed.as_str().to_string()),
                ("adjustment", "raw".to_string()),
                ("limit", PAGE_LIMIT.to_string()),
            ];
            if let Some(end) = end {
                query.push(("end", end.to_rfc3339_opts(SecondsFormat::Secs, true)));
            }
            if let Some(token) = &page_token {
                query.push(("page_token", token.clone()));
            }

            let page: BarsPage = self.get_json("/v2/stocks/bars", &query).await?;
            if let Some(mut page_bars) = page.bars.and_then(|mut by_symbol| by_symbol.remove(symbol)) {
                bars.append(&mut page_bars);
            }

            match page.next_page_token {
                Some(token) => page_token = Some(token),
                None => return Ok(bars),
            }
        }
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str, query: &[(&str, String)]) -> Result<T> {
        let url = format!("{}{}", self.base_url, path);
        for attempt in 1..=MAX_ATTEMPTS {
            let response = self
                .http
                .get(&url)
                .header("APCA-API-KEY-ID", &self.key_id)
                .header("APCA-API-SECRET-KEY", &self.secret_key)
                .query(query)
                .send()
                .await;

            let wait = match response {
                Ok(resp) if resp.status().is_success() => {
                    let body = resp.bytes().await.context("reading response body")?;
                    return serde_json::from_slice(&body)
                        .with_context(|| format!("parsing JSON from {path}"));
                }
                Ok(resp) if resp.status() == StatusCode::TOO_MANY_REQUESTS => {
                    rate_limit_wait(resp.headers())
                }
                Ok(resp) if resp.status().is_server_error() => backoff(attempt),
                Ok(resp) => {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    bail!("GET {path} failed with {status}: {body}");
                }
                Err(err) => {
                    warn!(%err, "request failed");
                    backoff(attempt)
                }
            };

            if attempt < MAX_ATTEMPTS {
                warn!(path, attempt, wait_secs = wait.as_secs(), "retrying");
                tokio::time::sleep(wait).await;
            }
        }
        bail!("GET {path} failed after {MAX_ATTEMPTS} attempts")
    }
}

pub fn env_var(name: &str) -> Result<String> {
    std::env::var(name).with_context(|| format!("environment variable {name} is not set"))
}

fn rate_limit_wait(headers: &HeaderMap) -> Duration {
    let reset = headers
        .get("x-ratelimit-reset")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<i64>().ok());
    let secs = reset.map_or(60, |reset| reset - Utc::now().timestamp());
    Duration::from_secs(secs.clamp(1, 60) as u64)
}

fn backoff(attempt: u32) -> Duration {
    Duration::from_secs(1 << attempt.min(5))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bars_page() {
        let json = r#"{"bars":{"AAPL":[{"c":105.43,"h":105.5,"l":105.4,"n":3,"o":105.41,"t":"2016-01-04T14:30:00Z","v":175,"vw":105.43}]},"next_page_token":"QUFQTA=="}"#;
        let page: BarsPage = serde_json::from_str(json).unwrap();
        let bars = &page.bars.unwrap()["AAPL"];
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].ts, "2016-01-04T14:30:00Z".parse::<DateTime<Utc>>().unwrap());
        assert_eq!(bars[0].open, 105.41);
        assert_eq!(bars[0].volume, 175);
        assert_eq!(bars[0].trade_count, 3);
        assert_eq!(page.next_page_token.as_deref(), Some("QUFQTA=="));
    }

    #[test]
    fn parses_empty_page() {
        let page: BarsPage = serde_json::from_str(r#"{"bars":{},"next_page_token":null}"#).unwrap();
        assert!(page.bars.unwrap().is_empty());
        assert!(page.next_page_token.is_none());
    }

    #[test]
    fn parses_clock() {
        let json = r#"{"is_open":true,"next_close":"2026-12-08T16:00:00-05:00","next_open":"2026-12-09T09:30:00-05:00","timestamp":"2026-12-08T10:53:52.651622581-05:00"}"#;
        let clock: Clock = serde_json::from_str(json).unwrap();
        assert!(clock.is_open);
        assert_eq!(clock.next_close, "2026-12-08T21:00:00Z".parse::<DateTime<Utc>>().unwrap());
        assert_eq!(clock.timestamp, "2026-12-08T15:53:52.651622581Z".parse::<DateTime<Utc>>().unwrap());
    }

    #[test]
    fn parses_calendar_including_half_day() {
        let json = r#"[{"close":"16:00","date":"2026-11-25","open":"09:30","session_close":"2000","session_open":"0400","settlement_date":"2026-11-27"},{"close":"13:00","date":"2026-11-27","open":"09:30","session_close":"1700","session_open":"0400","settlement_date":"2026-11-30"}]"#;
        let days: Vec<CalendarDay> = serde_json::from_str(json).unwrap();
        assert_eq!(days.len(), 2);
        assert_eq!(days[0].open, NaiveTime::from_hms_opt(9, 30, 0).unwrap());
        assert_eq!(days[0].session_close, NaiveTime::from_hms_opt(20, 0, 0).unwrap());
        assert_eq!(days[1].close, NaiveTime::from_hms_opt(13, 0, 0).unwrap());
        assert_eq!(days[1].session_close, NaiveTime::from_hms_opt(17, 0, 0).unwrap());
    }

    #[test]
    fn parses_feed_names() {
        assert_eq!("IEX".parse::<Feed>().unwrap(), Feed::Iex);
        assert_eq!("sip".parse::<Feed>().unwrap(), Feed::Sip);
        assert!("otc".parse::<Feed>().is_err());
    }

    #[test]
    fn clamps_recent_end_for_sip_only() {
        let now: DateTime<Utc> = "2026-12-04T18:00:00Z".parse().unwrap();
        let end: DateTime<Utc> = "2026-12-05T00:00:00Z".parse().unwrap();
        assert_eq!(Feed::Iex.clamp_end(end, now), now);
        assert_eq!(Feed::Sip.clamp_end(end, now), now - TimeDelta::minutes(16));
        let old_end: DateTime<Utc> = "2024-06-04T00:00:00Z".parse().unwrap();
        assert_eq!(Feed::Sip.clamp_end(old_end, now), old_end);
    }
}
