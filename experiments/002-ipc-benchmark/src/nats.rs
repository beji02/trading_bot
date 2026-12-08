use std::time::Duration;

use futures_util::StreamExt;
use tokio::runtime::Runtime;

use crate::frame::{self, handle_frame};
use crate::msg::{Event, KIND_BAR, KIND_QUOTE, KIND_TRADE, SYMBOLS, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::ready;
use crate::stats::{IDLE_TIMEOUT, SubStats};

pub const NATS_URL: &str = "127.0.0.1:4222";

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("runtime")
}

fn event_subject(event: &Event) -> String {
    let kind = match event.kind {
        KIND_QUOTE => "quote",
        KIND_TRADE => "trade",
        KIND_BAR => "bar",
        _ => "end",
    };
    let symbol = SYMBOLS.get(event.symbol_idx as usize).copied().unwrap_or("ALL");
    format!("bench.md.{symbol}.{kind}")
}

struct NatsSender {
    runtime: Runtime,
    client: async_nats::Client,
    frame: Vec<u8>,
}

impl NatsSender {
    fn publish(&mut self, subject: String) {
        let payload = self.frame.clone().into();
        self.runtime.block_on(self.client.publish(subject, payload)).expect("nats publish");
    }
}

impl Sender for NatsSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.publish(event_subject(event));
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.publish("bench.md.snapshot".to_string());
    }

    fn finish(&mut self) {
        self.runtime.block_on(self.client.flush()).expect("nats flush");
    }
}

pub fn publish(profile: &Profile, subscribers: usize) -> DriveResult {
    let runtime = runtime();
    let client = runtime.block_on(async_nats::connect(NATS_URL)).expect("nats connect");
    ready::wait(subscribers);
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut NatsSender { runtime, client, frame: Vec::with_capacity(8192) })
}

pub fn subscribe() -> SubStats {
    let runtime = runtime();
    let (_client, mut messages) = runtime.block_on(async {
        let client = async_nats::connect(NATS_URL).await.expect("nats connect");
        let messages = client.subscribe("bench.md.>").await.expect("subscribe");
        client.flush().await.expect("flush");
        (client, messages)
    });
    ready::announce_once();
    runtime.block_on(async {
        let mut stats = SubStats::new();
        while !stats.should_stop() {
            match tokio::time::timeout(IDLE_TIMEOUT, messages.next()).await {
                Ok(Some(msg)) => handle_frame(&mut stats, &msg.payload),
                Ok(None) => break,
                Err(_) => {}
            }
        }
        stats
    })
}
