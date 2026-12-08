use std::time::Duration;

use hdrhistogram::Histogram;
use serde::{Deserialize, Serialize};

use crate::msg::{Event, KIND_END};

pub fn now_ns() -> u64 {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

pub fn cpu_ms() -> f64 {
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let ms = |tv: libc::timeval| tv.tv_sec as f64 * 1000.0 + tv.tv_usec as f64 / 1000.0;
    ms(usage.ru_utime) + ms(usage.ru_stime)
}

/// Sleeps, then busy-waits the last ~200 µs for accuracy. Returns the nanoseconds spent spinning,
/// so the publisher's pacing cost can be subtracted from its CPU time.
pub fn wait_until(target_ns: u64) -> u64 {
    let mut spin_start = None;
    loop {
        let now = now_ns();
        if now >= target_ns {
            return spin_start.map_or(0, |start| now - start);
        }
        let left = target_ns - now;
        if left > 300_000 {
            std::thread::sleep(Duration::from_nanos(left - 200_000));
        } else {
            spin_start.get_or_insert(now);
            std::hint::spin_loop();
        }
    }
}

pub const IDLE_TIMEOUT: Duration = Duration::from_secs(3);

pub struct SubStats {
    hist: Histogram<u64>,
    pub received: u64,
    pub snapshots: u64,
    pub done: bool,
    first_ns: u64,
    last_ns: u64,
    pub last_activity_ns: u64,
    started_cpu_ms: f64,
    started_ns: u64,
}

impl SubStats {
    pub fn new() -> Self {
        Self {
            hist: Histogram::new_with_bounds(1, 60_000_000_000, 3).expect("histogram"),
            received: 0,
            snapshots: 0,
            done: false,
            first_ns: 0,
            last_ns: 0,
            last_activity_ns: now_ns(),
            started_cpu_ms: cpu_ms(),
            started_ns: now_ns(),
        }
    }

    pub fn on_event(&mut self, kind: u8, send_ns: u64) {
        let now = now_ns();
        self.last_activity_ns = now;
        if kind == KIND_END {
            self.done = true;
            return;
        }
        if self.received == 0 {
            self.first_ns = now;
        }
        self.last_ns = now;
        self.received += 1;
        self.hist.saturating_record(now.saturating_sub(send_ns).max(1));
    }

    pub fn on_raw_event(&mut self, event: &Event) {
        self.on_event(event.kind, event.send_ns);
    }

    pub fn on_snapshot(&mut self) {
        self.last_activity_ns = now_ns();
        self.snapshots += 1;
    }

    pub fn idle_too_long(&self) -> bool {
        self.received > 0 && now_ns() - self.last_activity_ns > IDLE_TIMEOUT.as_nanos() as u64
    }

    pub fn should_stop(&self) -> bool {
        self.done || self.idle_too_long() || now_ns() - self.started_ns > 300_000_000_000
    }

    pub fn report(&self, transport: &str, profile: &str, id: u32) -> SubReport {
        let us = |q: f64| self.hist.value_at_quantile(q) as f64 / 1000.0;
        let span_s = (self.last_ns.saturating_sub(self.first_ns)) as f64 / 1e9;
        SubReport {
            transport: transport.to_string(),
            profile: profile.to_string(),
            id,
            received: self.received,
            snapshots: self.snapshots,
            p50_us: us(0.50),
            p90_us: us(0.90),
            p99_us: us(0.99),
            p999_us: us(0.999),
            max_us: self.hist.max() as f64 / 1000.0,
            receive_rate: if span_s > 0.0 { self.received as f64 / span_s } else { 0.0 },
            cpu_ms: cpu_ms() - self.started_cpu_ms,
            wall_ms: (now_ns() - self.started_ns) as f64 / 1e6,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SubReport {
    pub transport: String,
    pub profile: String,
    pub id: u32,
    pub received: u64,
    pub snapshots: u64,
    pub p50_us: f64,
    pub p90_us: f64,
    pub p99_us: f64,
    pub p999_us: f64,
    pub max_us: f64,
    pub receive_rate: f64,
    pub cpu_ms: f64,
    pub wall_ms: f64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct PubReport {
    pub transport: String,
    pub profile: String,
    pub sent: u64,
    pub snapshots: u64,
    pub send_secs: f64,
    pub send_rate: f64,
    pub cpu_ms: f64,
    pub pacing_ms: f64,
    pub wall_ms: f64,
}
