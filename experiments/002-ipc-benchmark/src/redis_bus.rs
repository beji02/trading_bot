use std::time::{Duration, Instant};

use redis::Commands;

use crate::frame::{self, handle_frame};
use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::stats::SubStats;

pub const REDIS_PORT: &str = "47400";
const CHANNEL: &str = "bench.md";

fn client() -> redis::Client {
    redis::Client::open(format!("redis://127.0.0.1:{REDIS_PORT}/")).expect("redis url")
}

fn connect() -> redis::Connection {
    let client = client();
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match client.get_connection() {
            Ok(con) => return con,
            Err(err) if Instant::now() > deadline => panic!("redis connect: {err}"),
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

struct RedisSender {
    con: redis::Connection,
    frame: Vec<u8>,
}

impl RedisSender {
    fn publish(&mut self) {
        let _: i64 = self.con.publish(CHANNEL, &self.frame[..]).expect("redis publish");
    }
}

impl Sender for RedisSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.publish();
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.publish();
    }
}

pub fn publish(profile: &Profile, subscribers: usize) -> DriveResult {
    let mut con = connect();
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let (_, count): (String, usize) =
            redis::cmd("PUBSUB").arg("NUMSUB").arg(CHANNEL).query(&mut con).expect("numsub");
        if count >= subscribers {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut RedisSender { con, frame: Vec::with_capacity(8192) })
}

pub fn subscribe() -> SubStats {
    let mut con = connect();
    let mut pubsub = con.as_pubsub();
    pubsub.subscribe(CHANNEL).expect("subscribe");
    pubsub.set_read_timeout(Some(Duration::from_millis(100))).expect("timeout");
    let mut stats = SubStats::new();
    while !stats.should_stop() {
        match pubsub.get_message() {
            Ok(msg) => handle_frame(&mut stats, msg.get_payload_bytes()),
            Err(err) if err.is_timeout() => {}
            Err(_) => break,
        }
    }
    stats
}
