use std::fmt;
use std::str::FromStr;

use anyhow::{Result, bail};
use chrono::{DateTime, NaiveDateTime, NaiveTime, TimeZone, Timelike, Utc};
use chrono_tz::America::New_York;

use crate::alpaca::Bar;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Timeframe {
    Min1,
    Min5,
    Min15,
    Hour1,
    Day1,
}

impl Timeframe {
    pub fn as_str(self) -> &'static str {
        match self {
            Timeframe::Min1 => "1Min",
            Timeframe::Min5 => "5Min",
            Timeframe::Min15 => "15Min",
            Timeframe::Hour1 => "1Hour",
            Timeframe::Day1 => "1Day",
        }
    }

    fn step_seconds(self) -> Option<i64> {
        match self {
            Timeframe::Min1 => Some(60),
            Timeframe::Min5 => Some(5 * 60),
            Timeframe::Min15 => Some(15 * 60),
            Timeframe::Hour1 => Some(60 * 60),
            Timeframe::Day1 => None,
        }
    }
}

impl fmt::Display for Timeframe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Timeframe {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim() {
            "1Min" => Ok(Timeframe::Min1),
            "5Min" => Ok(Timeframe::Min5),
            "15Min" => Ok(Timeframe::Min15),
            "1Hour" => Ok(Timeframe::Hour1),
            "1Day" => Ok(Timeframe::Day1),
            other => bail!("unknown timeframe '{other}', expected 1Min, 5Min, 15Min, 1Hour or 1Day"),
        }
    }
}

pub fn new_york_time(ts: DateTime<Utc>) -> NaiveDateTime {
    ts.with_timezone(&New_York).naive_local()
}

pub fn is_regular_hours(ts: DateTime<Utc>) -> bool {
    let time = new_york_time(ts).time();
    let minute_of_day = time.hour() * 60 + time.minute();
    (9 * 60 + 30..16 * 60).contains(&minute_of_day)
}

pub fn aggregate(bars: &[Bar], timeframe: Timeframe) -> Vec<Bar> {
    let mut buckets: Vec<Bucket> = Vec::new();
    for bar in bars {
        let start = bucket_start(bar.ts, timeframe);
        match buckets.last_mut() {
            Some(bucket) if bucket.start == start => bucket.add(bar),
            _ => buckets.push(Bucket::new(start, bar)),
        }
    }
    buckets.into_iter().map(Bucket::finish).collect()
}

fn bucket_start(ts: DateTime<Utc>, timeframe: Timeframe) -> NaiveDateTime {
    let local = new_york_time(ts);
    match timeframe.step_seconds() {
        None => local.date().and_time(NaiveTime::MIN),
        Some(step) => {
            let secs = local.and_utc().timestamp();
            DateTime::from_timestamp(secs - secs.rem_euclid(step), 0)
                .map_or(local, |start| start.naive_utc())
        }
    }
}

struct Bucket {
    start: NaiveDateTime,
    bar: Bar,
    notional: f64,
}

impl Bucket {
    fn new(start: NaiveDateTime, first: &Bar) -> Self {
        let ts = New_York
            .from_local_datetime(&start)
            .earliest()
            .map_or(first.ts, |local| local.with_timezone(&Utc));
        Self {
            start,
            bar: Bar { ts, ..first.clone() },
            notional: first.vwap * first.volume as f64,
        }
    }

    fn add(&mut self, bar: &Bar) {
        self.bar.high = self.bar.high.max(bar.high);
        self.bar.low = self.bar.low.min(bar.low);
        self.bar.close = bar.close;
        self.bar.volume += bar.volume;
        self.bar.trade_count += bar.trade_count;
        self.notional += bar.vwap * bar.volume as f64;
    }

    fn finish(mut self) -> Bar {
        if self.bar.volume > 0 {
            self.bar.vwap = self.notional / self.bar.volume as f64;
        }
        self.bar
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(ts: &str, open: f64, high: f64, low: f64, close: f64, volume: u64, vwap: f64) -> Bar {
        Bar {
            ts: ts.parse().unwrap(),
            open,
            high,
            low,
            close,
            volume,
            trade_count: 1,
            vwap,
        }
    }

    #[test]
    fn parses_timeframes() {
        assert_eq!("5Min".parse::<Timeframe>().unwrap(), Timeframe::Min5);
        assert_eq!("1Day".parse::<Timeframe>().unwrap().to_string(), "1Day");
        assert!("2Min".parse::<Timeframe>().is_err());
    }

    #[test]
    fn detects_regular_hours_in_summer_and_winter() {
        let regular = |s: &str| is_regular_hours(s.parse().unwrap());
        assert!(!regular("2024-06-03T13:29:00Z"));
        assert!(regular("2024-06-03T13:30:00Z"));
        assert!(regular("2024-06-03T19:59:00Z"));
        assert!(!regular("2024-06-03T20:00:00Z"));
        assert!(regular("2024-01-03T14:30:00Z"));
        assert!(!regular("2024-01-03T13:30:00Z"));
    }

    #[test]
    fn aggregates_one_minute_bars_into_five_minute_bars() {
        let bars = vec![
            bar("2024-06-03T13:30:00Z", 10.0, 11.0, 9.5, 10.5, 100, 10.2),
            bar("2024-06-03T13:31:00Z", 10.5, 12.0, 10.0, 11.5, 300, 11.0),
            bar("2024-06-03T13:35:00Z", 11.5, 11.6, 11.0, 11.2, 50, 11.3),
        ];
        let out = aggregate(&bars, Timeframe::Min5);
        assert_eq!(out.len(), 2);
        let first = &out[0];
        assert_eq!(first.ts, "2024-06-03T13:30:00Z".parse::<DateTime<Utc>>().unwrap());
        assert_eq!((first.open, first.high, first.low, first.close), (10.0, 12.0, 9.5, 11.5));
        assert_eq!(first.volume, 400);
        assert_eq!(first.trade_count, 2);
        assert!((first.vwap - (10.2 * 100.0 + 11.0 * 300.0) / 400.0).abs() < 1e-9);
        assert_eq!(out[1].ts, "2024-06-03T13:35:00Z".parse::<DateTime<Utc>>().unwrap());
    }

    #[test]
    fn daily_bars_follow_the_new_york_date() {
        let bars = vec![
            bar("2024-06-03T13:30:00Z", 10.0, 10.0, 10.0, 10.0, 1, 10.0),
            bar("2024-06-03T23:59:00Z", 11.0, 11.0, 11.0, 11.0, 1, 11.0),
            bar("2024-06-04T13:30:00Z", 12.0, 12.0, 12.0, 12.0, 1, 12.0),
        ];
        let out = aggregate(&bars, Timeframe::Day1);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].ts, "2024-06-03T04:00:00Z".parse::<DateTime<Utc>>().unwrap());
        assert_eq!(out[0].close, 11.0);
        assert_eq!(out[1].ts, "2024-06-04T04:00:00Z".parse::<DateTime<Utc>>().unwrap());
    }

    #[test]
    fn one_minute_timeframe_keeps_bars_unchanged() {
        let bars = vec![
            bar("2024-06-03T13:30:00Z", 10.0, 11.0, 9.5, 10.5, 100, 10.2),
            bar("2024-06-03T13:31:00Z", 10.5, 12.0, 10.0, 11.5, 300, 11.0),
        ];
        assert_eq!(aggregate(&bars, Timeframe::Min1), bars);
    }
}
