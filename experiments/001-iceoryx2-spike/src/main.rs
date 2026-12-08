use core::time::Duration;
use std::time::Instant;

use iceoryx2::node::NodeView;
use iceoryx2::prelude::*;

#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[type_name("Snap")]
#[repr(C)]
pub struct Snap {
    pub seq: u64,
    pub ts_ns: i64,
    pub symbol: [u8; 16],
    pub prices: [f64; 30],
}

#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[type_name("Snap")]
#[repr(C)]
pub struct SnapV2 {
    pub seq: u64,
    pub extra: u64,
}

#[derive(Debug, Clone, Copy, ZeroCopySend)]
#[repr(C)]
pub struct Resp {
    pub index: u32,
    pub last: u8,
}

const SNAP: &str = "spike/v1/snap";
const CMD: &str = "spike/v1/cmd";

fn node() -> Node<ipc::Service> {
    NodeBuilder::new().create::<ipc::Service>().expect("node")
}

fn snap_service(node: &Node<ipc::Service>) -> iceoryx2::service::port_factory::publish_subscribe::PortFactory<ipc::Service, Snap, ()> {
    node.service_builder(&SNAP.try_into().unwrap())
        .publish_subscribe::<Snap>()
        .history_size(1)
        .subscriber_max_buffer_size(16)
        .max_subscribers(8)
        .max_publishers(1)
        .open_or_create()
        .expect("snap service")
}

fn now_ns() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as i64
}

fn publish(start_seq: u64) {
    let node = node();
    let service = snap_service(&node);
    let publisher = service.publisher_builder().create().expect("publisher");
    let mut seq = start_seq;
    while node.wait(Duration::from_millis(200)).is_ok() {
        seq += 1;
        let sample = publisher.loan_uninit().expect("loan");
        let mut symbol = [0u8; 16];
        symbol[..4].copy_from_slice(b"AAPL");
        let sample = sample.write_payload(Snap { seq, ts_ns: now_ns(), symbol, prices: [seq as f64; 30] });
        sample.send().expect("send");
        println!("pub seq={seq}");
    }
}

fn subscribe(hold: bool) {
    let node = node();
    let service = snap_service(&node);
    let subscriber = service.subscriber_builder().create().expect("subscriber");
    let mut held = Vec::new();
    let mut last_seq = 0u64;
    let mut last_rx = Instant::now();
    let mut paused = false;
    while node.wait(Duration::from_millis(5)).is_ok() {
        loop {
            match subscriber.receive() {
                Ok(Some(sample)) => {
                    let latency_us = (now_ns() - sample.ts_ns) as f64 / 1000.0;
                    let gap = if last_seq != 0 && sample.seq != last_seq + 1 { " GAP" } else { "" };
                    println!("sub seq={} latency={latency_us:.1}us{gap}", sample.seq);
                    last_seq = sample.seq;
                    last_rx = Instant::now();
                    if paused {
                        println!("sub RESUMED");
                        paused = false;
                    }
                    if hold {
                        held.push(sample);
                        if held.len() >= 2 {
                            println!("sub holding {} samples, sleeping", held.len());
                            std::thread::sleep(Duration::from_secs(3600));
                        }
                    }
                }
                Ok(None) => break,
                Err(err) => {
                    println!("sub receive error: {err:?}");
                    break;
                }
            }
        }
        if !paused && last_rx.elapsed() > Duration::from_secs(1) {
            println!("sub PAUSED (no data for 1s)");
            paused = true;
        }
    }
}

fn badtype() {
    let node = node();
    let result = node
        .service_builder(&SNAP.try_into().unwrap())
        .publish_subscribe::<SnapV2>()
        .open_or_create();
    match result {
        Ok(_) => println!("badtype: OPENED (unexpected)"),
        Err(err) => println!("badtype: refused: {err:?}"),
    }
}

fn server() {
    let node = node();
    let service = node
        .service_builder(&CMD.try_into().unwrap())
        .request_response::<u32, Resp>()
        .max_response_buffer_size(64)
        .open_or_create()
        .expect("cmd service");
    let server = service.server_builder().create().expect("server");
    while node.wait(Duration::from_millis(5)).is_ok() {
        while let Some(request) = server.receive().expect("receive") {
            let n = *request.payload();
            println!("server: request n={n}");
            for index in 0..n {
                request.send_copy(Resp { index, last: (index + 1 == n) as u8 }).expect("respond");
            }
        }
    }
}

fn client(n: u32) {
    let node = node();
    let service = node
        .service_builder(&CMD.try_into().unwrap())
        .request_response::<u32, Resp>()
        .max_response_buffer_size(64)
        .open_or_create()
        .expect("cmd service");
    let client = service.client_builder().create().expect("client");
    let pending = client.send_copy(n).expect("send request");
    let started = Instant::now();
    let mut got = 0;
    while node.wait(Duration::from_millis(5)).is_ok() && started.elapsed() < Duration::from_secs(3) {
        while let Some(response) = pending.receive().expect("receive response") {
            got += 1;
            if response.last == 1 {
                println!("client: got {got} responses, last index {}", response.index);
                return;
            }
        }
    }
    println!("client: timeout after {got} responses (server connected: {})", pending.is_connected());
}

fn clean() {
    Node::<ipc::Service>::list(Config::global_config(), |state| {
        match state {
            NodeState::Alive(view) => println!("node alive: {:?}", view.id()),
            NodeState::Dead(view) => {
                println!("node DEAD: {:?} -> removing stale resources", view.id());
                match view.try_remove_stale_resources() {
                    Ok(()) => println!("  removed"),
                    Err(err) => println!("  cleanup failed: {err:?}"),
                }
            }
            other => println!("node other: {other:?}"),
        }
        CallbackProgression::Continue
    })
    .expect("list");
}

fn main() {
    set_log_level(LogLevel::Warn);
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("pub") => publish(args.get(2).and_then(|s| s.parse().ok()).unwrap_or(0)),
        Some("sub") => subscribe(false),
        Some("hold") => subscribe(true),
        Some("badtype") => badtype(),
        Some("server") => server(),
        Some("client") => client(args.get(2).and_then(|s| s.parse().ok()).unwrap_or(10)),
        Some("clean") => clean(),
        _ => eprintln!("usage: ipc_spike pub [start]|sub|hold|badtype|server|client [n]|clean"),
    }
}
