use std::time::Duration;

use crate::msg::{Event, Snapshot, end_event, make_event, make_snapshot};
use crate::stats::{now_ns, wait_until};

#[derive(Debug, Clone, Copy)]
pub struct Profile {
    pub name: &'static str,
    pub steady_rate: f64,
    pub duration_s: f64,
    pub burst_every_s: f64,
    pub burst_size: u64,
    pub unpaced_events: u64,
}

pub const PROFILES: [Profile; 5] = [
    Profile { name: "smoke", steady_rate: 1_000.0, duration_s: 2.0, burst_every_s: 1.0, burst_size: 500, unpaced_events: 0 },
    Profile { name: "iex", steady_rate: 500.0, duration_s: 20.0, burst_every_s: 5.0, burst_size: 1_000, unpaced_events: 0 },
    Profile { name: "sip", steady_rate: 20_000.0, duration_s: 10.0, burst_every_s: 2.0, burst_size: 10_000, unpaced_events: 0 },
    Profile { name: "idle", steady_rate: 0.0, duration_s: 10.0, burst_every_s: 0.0, burst_size: 0, unpaced_events: 0 },
    Profile { name: "max", steady_rate: 0.0, duration_s: 0.0, burst_every_s: 0.0, burst_size: 0, unpaced_events: 1_000_000 },
];

pub fn profile(name: &str) -> Profile {
    *PROFILES.iter().find(|p| p.name == name).unwrap_or_else(|| panic!("unknown profile {name}"))
}

impl Profile {
    pub fn schedule(&self) -> Vec<u64> {
        if self.unpaced_events > 0 {
            return vec![0; self.unpaced_events as usize];
        }
        let mut offsets = Vec::new();
        let steady = (self.steady_rate * self.duration_s) as u64;
        for i in 0..steady {
            offsets.push((i as f64 * 1e9 / self.steady_rate) as u64);
        }
        let mut at = self.burst_every_s / 2.0;
        while self.burst_size > 0 && at < self.duration_s {
            let offset = (at * 1e9) as u64;
            offsets.extend(std::iter::repeat_n(offset, self.burst_size as usize));
            at += self.burst_every_s;
        }
        offsets.sort_unstable();
        offsets
    }
}

pub trait Sender {
    fn send_event(&mut self, event: &Event);
    fn send_snapshot(&mut self, snapshot: &Snapshot);
    fn finish(&mut self) {}
}

pub struct DriveResult {
    pub sent: u64,
    pub snapshots: u64,
    pub send_secs: f64,
    pub pacing_ms: f64,
}

pub fn drive(profile: &Profile, sender: &mut dyn Sender) -> DriveResult {
    let schedule = profile.schedule();
    let start = now_ns();
    let mut next_snapshot = start;
    let mut snapshots = 0u64;
    let mut last = Event::default();
    let mut pacing_ns = 0u64;
    for (seq, offset) in schedule.iter().enumerate() {
        pacing_ns += wait_until(start + offset);
        let now = now_ns();
        if now >= next_snapshot {
            sender.send_snapshot(&make_snapshot(snapshots, now, &last));
            snapshots += 1;
            next_snapshot += 1_000_000_000;
        }
        last = make_event(seq as u64, now_ns());
        sender.send_event(&last);
    }
    let end = start + (profile.duration_s * 1e9) as u64;
    while now_ns() < end {
        if now_ns() >= next_snapshot {
            sender.send_snapshot(&make_snapshot(snapshots, now_ns(), &last));
            snapshots += 1;
            next_snapshot += 1_000_000_000;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let send_secs = (now_ns() - start) as f64 / 1e9;
    for _ in 0..3 {
        std::thread::sleep(Duration::from_millis(20));
        sender.send_event(&end_event(now_ns()));
    }
    sender.finish();
    DriveResult { sent: schedule.len() as u64, snapshots, send_secs, pacing_ms: pacing_ns as f64 / 1e6 }
}
