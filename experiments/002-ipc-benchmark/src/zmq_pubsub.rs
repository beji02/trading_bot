use std::path::PathBuf;
use std::time::Duration;

use crate::frame::{self, handle_frame};
use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::stats::SubStats;

const HIGH_WATER_MARK: i32 = 16_384;

pub fn ipc_path() -> PathBuf {
    std::env::temp_dir().join("ipcbench_zmq")
}

fn endpoint() -> String {
    format!("ipc://{}", ipc_path().display())
}

struct ZmqSender {
    socket: zmq::Socket,
    frame: Vec<u8>,
}

impl Sender for ZmqSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.socket.send(&self.frame[..], 0).expect("zmq send");
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.socket.send(&self.frame[..], 0).expect("zmq send");
    }
}

pub fn publish(profile: &Profile, subscribers: usize) -> DriveResult {
    let context = zmq::Context::new();
    let socket = context.socket(zmq::XPUB).expect("xpub socket");
    socket.set_sndhwm(HIGH_WATER_MARK).expect("hwm");
    socket.set_xpub_verbose(true).expect("verbose");
    socket.set_linger(1000).expect("linger");
    socket.set_rcvtimeo(15_000).expect("rcvtimeo");
    socket.bind(&endpoint()).expect("bind");
    let mut joined = 0;
    while joined < subscribers {
        match socket.recv_bytes(0) {
            Ok(msg) if msg.first() == Some(&1) => joined += 1,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut ZmqSender { socket, frame: Vec::with_capacity(8192) })
}

pub fn subscribe() -> SubStats {
    let context = zmq::Context::new();
    let socket = context.socket(zmq::SUB).expect("sub socket");
    socket.set_rcvhwm(HIGH_WATER_MARK).expect("hwm");
    socket.set_rcvtimeo(100).expect("rcvtimeo");
    socket.set_linger(0).expect("linger");
    socket.connect(&endpoint()).expect("connect");
    socket.set_subscribe(b"").expect("subscribe");
    let mut stats = SubStats::new();
    while !stats.should_stop() {
        match socket.recv_bytes(0) {
            Ok(msg) => handle_frame(&mut stats, &msg),
            Err(zmq::Error::EAGAIN) => {}
            Err(_) => break,
        }
    }
    stats
}
