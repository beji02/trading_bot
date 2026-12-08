use std::io::{ErrorKind, Read};

use crate::msg::{Event, Snapshot};
use crate::stats::SubStats;

pub const TAG_EVENT: u8 = 0;
pub const TAG_SNAPSHOT: u8 = 1;
pub const EVENT_FRAME: usize = 1 + size_of::<Event>();
pub const SNAPSHOT_FRAME: usize = 1 + size_of::<Snapshot>();

pub fn event_frame(event: &Event, out: &mut Vec<u8>) {
    out.clear();
    out.push(TAG_EVENT);
    out.extend_from_slice(bytemuck::bytes_of(event));
}

pub fn snapshot_frame(snapshot: &Snapshot, out: &mut Vec<u8>) {
    out.clear();
    out.push(TAG_SNAPSHOT);
    out.extend_from_slice(bytemuck::bytes_of(snapshot));
}

pub fn frame_len(tag: u8) -> usize {
    if tag == TAG_EVENT { EVENT_FRAME } else { SNAPSHOT_FRAME }
}

pub fn handle_frame(stats: &mut SubStats, frame: &[u8]) {
    match frame.first() {
        Some(&TAG_EVENT) if frame.len() == EVENT_FRAME => {
            stats.on_raw_event(&bytemuck::pod_read_unaligned::<Event>(&frame[1..]));
        }
        Some(&TAG_SNAPSHOT) => stats.on_snapshot(),
        _ => {}
    }
}

pub fn read_stream(mut reader: impl Read, stats: &mut SubStats) {
    let mut buf = vec![0u8; SNAPSHOT_FRAME];
    while !stats.should_stop() {
        match reader.read_exact(&mut buf[..1]) {
            Ok(()) => {}
            Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => continue,
            Err(_) => break,
        }
        let len = frame_len(buf[0]);
        if reader.read_exact(&mut buf[1..len]).is_err() {
            break;
        }
        handle_frame(stats, &buf[..len]);
    }
}

pub struct TailParser {
    pending: Vec<u8>,
}

impl TailParser {
    pub fn new() -> Self {
        Self { pending: Vec::with_capacity(1 << 20) }
    }

    pub fn feed(&mut self, bytes: &[u8], stats: &mut SubStats) {
        self.pending.extend_from_slice(bytes);
        let mut at = 0;
        while at < self.pending.len() {
            let len = frame_len(self.pending[at]);
            if at + len > self.pending.len() {
                break;
            }
            handle_frame(stats, &self.pending[at..at + len]);
            at += len;
        }
        self.pending.drain(..at);
    }
}
