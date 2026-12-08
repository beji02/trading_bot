mod frame;
mod ice;
mod journal;
mod kernel;
mod msg;
mod nats;
mod profile;
mod ready;
mod redis_bus;
mod ring;
mod sock;
mod stats;
mod zmq_pubsub;

use std::io::Read;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use serde::Serialize;

use crate::profile::{DriveResult, profile};
use crate::stats::{PubReport, SubReport, cpu_ms, now_ns};

const TRANSPORTS: [&str; 15] = [
    "ice-poll-1ms",
    "shm-ring",
    "journal-bin",
    "uds-bin",
    "tcp-bin",
    "udp-bin",
    "fifo-bin",
    "mq-bin",
    "zmq-bin",
    "ws-json",
    "nats-bin",
    "redis-bin",
    "ice-poll-5ms",
    "ice-event",
    "ice-spin",
];

#[derive(Parser)]
#[command(about = "Benchmark of ways to move market data between processes")]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the whole matrix: every transport x every profile
    Run {
        #[arg(long, value_delimiter = ',', default_values_t = TRANSPORTS.map(String::from))]
        transports: Vec<String>,
        #[arg(long, value_delimiter = ',', default_values_t = ["iex", "sip", "max", "idle"].map(String::from))]
        profiles: Vec<String>,
        #[arg(long, default_value_t = 3)]
        subscribers: usize,
        /// Path to a nats-server binary; nats-bin is skipped without it
        #[arg(long)]
        nats_server: Option<PathBuf>,
        /// Path to a redis-server binary; redis-bin is skipped without it
        #[arg(long)]
        redis_server: Option<PathBuf>,
        #[arg(long)]
        json_out: Option<PathBuf>,
    },
    /// One publisher process (started by `run`)
    Pub {
        #[arg(long)]
        transport: String,
        #[arg(long)]
        profile: String,
        #[arg(long)]
        subscribers: usize,
    },
    /// One subscriber process (started by `run`)
    Sub {
        #[arg(long)]
        transport: String,
        #[arg(long)]
        profile: String,
        #[arg(long)]
        id: u32,
    },
}

fn main() {
    iceoryx2::prelude::set_log_level(iceoryx2::prelude::LogLevel::Error);
    match Cli::parse().command {
        Cmd::Run { transports, profiles, subscribers, nats_server, redis_server, json_out } => {
            run_matrix(&transports, &profiles, subscribers, nats_server, redis_server, json_out)
        }
        Cmd::Pub { transport, profile: name, subscribers } => {
            let started_ns = now_ns();
            let started_cpu = cpu_ms();
            let p = profile(&name);
            let result: DriveResult = match transport.as_str() {
                "ice-poll-1ms" => ice::publish(ice::Wake::Poll(Duration::from_millis(1)), &p, subscribers),
                "ice-poll-5ms" => ice::publish(ice::Wake::Poll(Duration::from_millis(5)), &p, subscribers),
                "ice-event" => ice::publish(ice::Wake::Event, &p, subscribers),
                "ice-spin" => ice::publish(ice::Wake::Spin, &p, subscribers),
                "shm-ring" => ring::publish(&p, subscribers),
                "journal-bin" => journal::publish(&p, subscribers),
                "uds-bin" => sock::publish_binary(sock::Socket::Unix, &p, subscribers),
                "tcp-bin" => sock::publish_binary(sock::Socket::Tcp, &p, subscribers),
                "udp-bin" => kernel::publish_udp(&p, subscribers),
                "fifo-bin" => kernel::publish_fifo(&p, subscribers),
                "mq-bin" => kernel::publish_mq(&p, subscribers),
                "zmq-bin" => zmq_pubsub::publish(&p, subscribers),
                "ws-json" => sock::publish_ws(&p, subscribers),
                "nats-bin" => nats::publish(&p, subscribers),
                "redis-bin" => redis_bus::publish(&p, subscribers),
                other => panic!("unknown transport {other}"),
            };
            let report = PubReport {
                transport,
                profile: name,
                sent: result.sent,
                snapshots: result.snapshots,
                send_secs: result.send_secs,
                send_rate: result.sent as f64 / result.send_secs.max(1e-9),
                cpu_ms: cpu_ms() - started_cpu,
                pacing_ms: result.pacing_ms,
                wall_ms: (now_ns() - started_ns) as f64 / 1e6,
            };
            println!("{}", serde_json::to_string(&report).unwrap());
        }
        Cmd::Sub { transport, profile: name, id } => {
            let stats = match transport.as_str() {
                "ice-poll-1ms" => ice::subscribe(ice::Wake::Poll(Duration::from_millis(1))),
                "ice-poll-5ms" => ice::subscribe(ice::Wake::Poll(Duration::from_millis(5))),
                "ice-event" => ice::subscribe(ice::Wake::Event),
                "ice-spin" => ice::subscribe(ice::Wake::Spin),
                "shm-ring" => ring::subscribe(),
                "journal-bin" => journal::subscribe(),
                "uds-bin" => sock::subscribe_binary(sock::Socket::Unix),
                "tcp-bin" => sock::subscribe_binary(sock::Socket::Tcp),
                "udp-bin" => kernel::subscribe_udp(),
                "fifo-bin" => kernel::subscribe_fifo(id),
                "mq-bin" => kernel::subscribe_mq(id),
                "zmq-bin" => zmq_pubsub::subscribe(),
                "ws-json" => sock::subscribe_ws(),
                "nats-bin" => nats::subscribe(),
                "redis-bin" => redis_bus::subscribe(),
                other => panic!("unknown transport {other}"),
            };
            println!("{}", serde_json::to_string(&stats.report(&transport, &name, id)).unwrap());
        }
    }
}

#[derive(Debug, Serialize)]
struct Row {
    profile: String,
    transport: String,
    sent: u64,
    subscribers: usize,
    lost: u64,
    loss_pct: f64,
    p50_us: f64,
    p99_us: f64,
    p999_us: f64,
    max_us: f64,
    send_rate: f64,
    min_receive_rate: f64,
    cpu_total_ms: f64,
    publisher_cpu_ms: f64,
    readers_cpu_ms: f64,
    broker_cpu_ms: f64,
    cpu_cores: f64,
    cpu_us_per_delivered_msg: f64,
    publisher: PubReport,
    subscribers_detail: Vec<SubReport>,
}

fn spawn(exe: &PathBuf, args: &[&str]) -> Child {
    Command::new(exe)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn")
}

fn finish<T: serde::de::DeserializeOwned>(mut child: Child, timeout: Duration) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait().expect("wait") {
            Some(_) => break,
            None if Instant::now() > deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    }
    let mut out = String::new();
    child.stdout.take()?.read_to_string(&mut out).ok()?;
    let line = out.lines().rev().find(|line| line.starts_with('{'))?;
    serde_json::from_str(line).ok()
}

fn process_cpu_ms(pid: u32) -> f64 {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else { return 0.0 };
    let after = stat.rsplit_once(')').map(|(_, rest)| rest).unwrap_or("");
    let fields: Vec<&str> = after.split_whitespace().collect();
    let ticks: f64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0.0)
        + fields.get(12).and_then(|v| v.parse::<f64>().ok()).unwrap_or(0.0);
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    ticks * 1000.0 / hz
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values[values.len() / 2]
}

struct Broker {
    transport: &'static str,
    child: Child,
}

fn start_broker(transport: &'static str, path: &PathBuf, args: &[&str]) -> Broker {
    let child = Command::new(path)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|err| panic!("start {}: {err}", path.display()));
    std::thread::sleep(Duration::from_millis(500));
    Broker { transport, child }
}

fn cleanup(subscribers: usize) {
    let _ = std::fs::remove_file(sock::uds_path());
    let _ = std::fs::remove_file(journal::journal_path());
    let _ = std::fs::remove_file(ring::ring_path());
    let _ = std::fs::remove_file(zmq_pubsub::ipc_path());
    for id in 0..subscribers {
        let _ = std::fs::remove_file(kernel::fifo_path(id));
    }
    kernel::mq_cleanup(subscribers);
}

fn run_matrix(
    transports: &[String],
    profiles: &[String],
    subscribers: usize,
    nats_server: Option<PathBuf>,
    redis_server: Option<PathBuf>,
    json_out: Option<PathBuf>,
) {
    let exe = std::env::current_exe().expect("own path");
    let wants = |name: &str| transports.iter().any(|t| t == name);
    let mut brokers = Vec::new();
    if let Some(path) = nats_server.as_ref().filter(|_| wants("nats-bin")) {
        brokers.push(start_broker("nats-bin", path, &["-a", "127.0.0.1", "-p", "4222"]));
    }
    if let Some(path) = redis_server.as_ref().filter(|_| wants("redis-bin")) {
        let port = redis_bus::REDIS_PORT;
        let args = ["--port", port, "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"];
        brokers.push(start_broker("redis-bin", path, &args));
    }

    let mut rows = Vec::new();
    println!(
        "| profile | transport | lost | p50 µs | p99 µs | p99.9 µs | max µs | CPU cores | CPU µs/msg | min recv msg/s |"
    );
    println!("|---|---|---|---|---|---|---|---|---|---|");
    for profile_name in profiles {
        for transport in transports {
            let needs_broker = matches!(transport.as_str(), "nats-bin" | "redis-bin");
            let broker = brokers.iter().find(|b| b.transport == transport);
            if needs_broker && broker.is_none() {
                eprintln!("skipping {transport}: no broker binary given");
                continue;
            }
            cleanup(subscribers);
            let subs: Vec<Child> = (0..subscribers)
                .map(|id| {
                    let id = id.to_string();
                    spawn(&exe, &["sub", "--transport", transport, "--profile", profile_name, "--id", &id])
                })
                .collect();
            std::thread::sleep(Duration::from_millis(300));
            let broker_before = broker.map(|b| process_cpu_ms(b.child.id())).unwrap_or(0.0);
            let n = subscribers.to_string();
            let publisher = spawn(
                &exe,
                &["pub", "--transport", transport, "--profile", profile_name, "--subscribers", &n],
            );
            let pub_report: Option<PubReport> = finish(publisher, Duration::from_secs(240));
            let sub_reports: Vec<SubReport> =
                subs.into_iter().filter_map(|child| finish(child, Duration::from_secs(60))).collect();
            let broker_cpu_ms = broker.map(|b| process_cpu_ms(b.child.id())).unwrap_or(0.0) - broker_before;
            let Some(publisher) = pub_report else {
                eprintln!("{profile_name}/{transport}: publisher failed");
                continue;
            };
            if sub_reports.len() != subscribers {
                eprintln!("{profile_name}/{transport}: only {} subscribers reported", sub_reports.len());
            }
            let expected = publisher.sent * subscribers as u64;
            let received: u64 = sub_reports.iter().map(|s| s.received).sum();
            let lost = expected.saturating_sub(received);
            let fold_max = |f: fn(&SubReport) -> f64| sub_reports.iter().map(f).fold(0.0, f64::max);
            let mut p50s: Vec<f64> = sub_reports.iter().map(|s| s.p50_us).collect();
            let publisher_cpu_ms = (publisher.cpu_ms - publisher.pacing_ms).max(0.0);
            let readers_cpu_ms = sub_reports.iter().map(|s| s.cpu_ms).sum::<f64>();
            let cpu_total_ms = publisher_cpu_ms + readers_cpu_ms + broker_cpu_ms;
            let row = Row {
                profile: profile_name.clone(),
                transport: transport.clone(),
                sent: publisher.sent,
                subscribers,
                lost,
                loss_pct: lost as f64 * 100.0 / expected.max(1) as f64,
                p50_us: if p50s.is_empty() { 0.0 } else { median(&mut p50s) },
                p99_us: fold_max(|s| s.p99_us),
                p999_us: fold_max(|s| s.p999_us),
                max_us: fold_max(|s| s.max_us),
                send_rate: publisher.send_rate,
                min_receive_rate: sub_reports.iter().map(|s| s.receive_rate).fold(f64::INFINITY, f64::min),
                cpu_total_ms,
                publisher_cpu_ms,
                readers_cpu_ms,
                broker_cpu_ms,
                cpu_cores: cpu_total_ms / publisher.wall_ms.max(1.0),
                cpu_us_per_delivered_msg: cpu_total_ms * 1000.0 / received.max(1) as f64,
                publisher,
                subscribers_detail: sub_reports,
            };
            println!(
                "| {} | {} | {} ({:.2}%) | {:.0} | {:.0} | {:.0} | {:.0} | {:.2} | {:.2} | {:.0} |",
                row.profile,
                row.transport,
                row.lost,
                row.loss_pct,
                row.p50_us,
                row.p99_us,
                row.p999_us,
                row.max_us,
                row.cpu_cores,
                row.cpu_us_per_delivered_msg,
                row.min_receive_rate,
            );
            rows.push(row);
            std::thread::sleep(Duration::from_millis(500));
        }
    }
    cleanup(subscribers);
    for broker in &mut brokers {
        let _ = broker.child.kill();
        let _ = broker.child.wait();
    }
    if let Some(path) = json_out {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).expect("results dir");
        }
        std::fs::write(&path, serde_json::to_string_pretty(&rows).unwrap()).expect("write results");
        eprintln!("results written to {}", path.display());
    }
}
