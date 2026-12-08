use anyhow::{Context, Result};
use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone, Utc};
use chrono_tz::America::New_York;

use crate::alpaca::CalendarDay;
use crate::msg::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TradingDay {
    pub date: NaiveDate,
    pub pre_open: DateTime<Utc>,
    pub open: DateTime<Utc>,
    pub close: DateTime<Utc>,
    pub after_close: DateTime<Utc>,
}

fn new_york(date: NaiveDate, time: NaiveTime) -> Result<DateTime<Utc>> {
    New_York
        .from_local_datetime(&date.and_time(time))
        .single()
        .map(|local| local.with_timezone(&Utc))
        .with_context(|| format!("{date} {time} is not a unique New York time"))
}

impl TradingDay {
    pub fn new(
        date: NaiveDate,
        pre_open: NaiveTime,
        open: NaiveTime,
        close: NaiveTime,
        after_close: NaiveTime,
    ) -> Result<Self> {
        Ok(Self {
            date,
            pre_open: new_york(date, pre_open)?,
            open: new_york(date, open)?,
            close: new_york(date, close)?,
            after_close: new_york(date, after_close)?,
        })
    }

    pub fn from_calendar(day: &CalendarDay) -> Result<Self> {
        Self::new(day.date, day.session_open, day.open, day.close, day.session_close)
    }

    pub fn session_at(&self, now: DateTime<Utc>) -> Session {
        if now < self.pre_open || now >= self.after_close {
            Session::Closed
        } else if now < self.open {
            Session::Pre
        } else if now < self.close {
            Session::Regular
        } else {
            Session::After
        }
    }

    fn boundaries(&self) -> [DateTime<Utc>; 4] {
        [self.pre_open, self.open, self.close, self.after_close]
    }
}

#[derive(Debug, Clone, Default)]
pub struct Schedule {
    days: Vec<TradingDay>,
}

impl Schedule {
    pub fn new(mut days: Vec<TradingDay>) -> Self {
        days.sort_by_key(|day| day.date);
        Self { days }
    }

    pub fn from_calendar(calendar: &[CalendarDay]) -> Result<Self> {
        let days = calendar.iter().map(TradingDay::from_calendar).collect::<Result<Vec<_>>>()?;
        Ok(Self::new(days))
    }

    pub fn session_at(&self, now: DateTime<Utc>) -> Session {
        self.days
            .iter()
            .find(|day| day.pre_open <= now && now < day.after_close)
            .map_or(Session::Closed, |day| day.session_at(now))
    }

    pub fn next_change(&self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.days.iter().flat_map(TradingDay::boundaries).find(|&at| at > now)
    }

    pub fn covers(&self, now: DateTime<Utc>) -> bool {
        self.next_change(now).is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    fn calendar() -> Schedule {
        let json = r#"[
            {"close":"16:00","date":"2026-11-25","open":"09:30","session_close":"2000","session_open":"0400","settlement_date":"2026-11-27"},
            {"close":"13:00","date":"2026-11-27","open":"09:30","session_close":"1700","session_open":"0400","settlement_date":"2026-11-30"},
            {"close":"16:00","date":"2026-11-30","open":"09:30","session_close":"2000","session_open":"0400","settlement_date":"2026-12-01"}
        ]"#;
        let days: Vec<CalendarDay> = serde_json::from_str(json).unwrap();
        Schedule::from_calendar(&days).unwrap()
    }

    #[test]
    fn normal_day_sessions() {
        let schedule = calendar();
        assert_eq!(schedule.session_at(utc("2026-11-25T08:59:59Z")), Session::Closed);
        assert_eq!(schedule.session_at(utc("2026-11-25T09:00:00Z")), Session::Pre);
        assert_eq!(schedule.session_at(utc("2026-11-25T14:29:59Z")), Session::Pre);
        assert_eq!(schedule.session_at(utc("2026-11-25T14:30:00Z")), Session::Regular);
        assert_eq!(schedule.session_at(utc("2026-11-25T20:59:59Z")), Session::Regular);
        assert_eq!(schedule.session_at(utc("2026-11-25T21:00:00Z")), Session::After);
        assert_eq!(schedule.session_at(utc("2026-11-26T00:59:59Z")), Session::After);
        assert_eq!(schedule.session_at(utc("2026-11-26T01:00:00Z")), Session::Closed);
    }

    #[test]
    fn holiday_is_closed() {
        assert_eq!(calendar().session_at(utc("2026-11-26T15:00:00Z")), Session::Closed);
    }

    #[test]
    fn half_day_closes_early() {
        let schedule = calendar();
        assert_eq!(schedule.session_at(utc("2026-11-27T17:59:59Z")), Session::Regular);
        assert_eq!(schedule.session_at(utc("2026-11-27T18:00:00Z")), Session::After);
        assert_eq!(schedule.session_at(utc("2026-11-27T21:59:59Z")), Session::After);
        assert_eq!(schedule.session_at(utc("2026-11-27T22:00:00Z")), Session::Closed);
    }

    #[test]
    fn weekend_is_closed() {
        assert_eq!(calendar().session_at(utc("2026-11-28T15:00:00Z")), Session::Closed);
        assert_eq!(calendar().session_at(utc("2026-11-29T15:00:00Z")), Session::Closed);
    }

    #[test]
    fn daylight_saving_moves_the_utc_open() {
        let time = |h, m| NaiveTime::from_hms_opt(h, m, 0).unwrap();
        let day = |d| TradingDay::new(d, time(4, 0), time(9, 30), time(16, 0), time(20, 0)).unwrap();
        let winter = day(NaiveDate::from_ymd_opt(2026, 3, 6).unwrap());
        let summer = day(NaiveDate::from_ymd_opt(2026, 3, 9).unwrap());
        assert_eq!(winter.open, utc("2026-03-06T14:30:00Z"));
        assert_eq!(summer.open, utc("2026-03-09T13:30:00Z"));
    }

    #[test]
    fn next_change_walks_the_boundaries() {
        let schedule = calendar();
        assert_eq!(schedule.next_change(utc("2026-11-25T12:00:00Z")), Some(utc("2026-11-25T14:30:00Z")));
        assert_eq!(schedule.next_change(utc("2026-11-25T14:30:00Z")), Some(utc("2026-11-25T21:00:00Z")));
        assert_eq!(schedule.next_change(utc("2026-11-26T03:00:00Z")), Some(utc("2026-11-27T09:00:00Z")));
        assert_eq!(schedule.next_change(utc("2026-12-01T03:00:00Z")), None);
        assert!(!schedule.covers(utc("2026-12-01T03:00:00Z")));
    }
}
