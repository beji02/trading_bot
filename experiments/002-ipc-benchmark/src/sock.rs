use std::io::{BufReader, ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use tungstenite::{Message, WebSocket};

use crate::frame;
use crate::msg::{Event, JsonMsg, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::stats::{IDLE_TIMEOUT, SubStats};

const TCP_ADDR: &str = "127.0.0.1:47101";
const WS_ADDR: &str = "127.0.0.1:47102";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Socket {
    Unix,
    Tcp,
}

pub fn uds_path() -> PathBuf {
    std::env::temp_dir().join("ipc_benchmark.sock")
}

fn connect_retry<T>(mut connect: impl FnMut() -> std::io::Result<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match connect() {
            Ok(stream) => return stream,
            Err(err) if Instant::now() > deadline => panic!("connect failed: {err}"),
            Err(_) => std::thread::sleep(Duration::from_millis(10)),
        }
    }
}

pub struct BinarySender {
    streams: Vec<Box<dyn Write>>,
    frame: Vec<u8>,
}

impl BinarySender {
    pub fn new(streams: Vec<Box<dyn Write>>) -> Self {
        Self { streams, frame: Vec::with_capacity(8192) }
    }

    fn write_all(&mut self) {
        let frame = &self.frame;
        self.streams.retain_mut(|stream| stream.write_all(frame).is_ok());
    }
}

impl Sender for BinarySender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.write_all();
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.write_all();
    }
}

pub fn publish_binary(socket: Socket, profile: &Profile, subscribers: usize) -> DriveResult {
    let mut streams: Vec<Box<dyn Write>> = Vec::new();
    match socket {
        Socket::Unix => {
            let path = uds_path();
            let _ = std::fs::remove_file(&path);
            let listener = UnixListener::bind(&path).expect("bind unix socket");
            for _ in 0..subscribers {
                streams.push(Box::new(listener.accept().expect("accept").0));
            }
        }
        Socket::Tcp => {
            let listener = TcpListener::bind(TCP_ADDR).expect("bind tcp");
            for _ in 0..subscribers {
                let stream = listener.accept().expect("accept").0;
                stream.set_nodelay(true).expect("nodelay");
                streams.push(Box::new(stream));
            }
        }
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut BinarySender::new(streams))
}

pub fn subscribe_binary(socket: Socket) -> SubStats {
    let stream: Box<dyn Read> = match socket {
        Socket::Unix => {
            let stream = connect_retry(|| UnixStream::connect(uds_path()));
            stream.set_read_timeout(Some(IDLE_TIMEOUT)).expect("timeout");
            Box::new(stream)
        }
        Socket::Tcp => {
            let stream = connect_retry(|| TcpStream::connect(TCP_ADDR));
            stream.set_nodelay(true).expect("nodelay");
            stream.set_read_timeout(Some(IDLE_TIMEOUT)).expect("timeout");
            Box::new(stream)
        }
    };
    let mut stats = SubStats::new();
    frame::read_stream(BufReader::with_capacity(1 << 16, stream), &mut stats);
    stats
}

struct JsonSender {
    clients: Vec<WebSocket<TcpStream>>,
}

impl JsonSender {
    fn broadcast(&mut self, msg: &JsonMsg) {
        let message = Message::text(serde_json::to_string(msg).expect("json"));
        self.clients.retain_mut(|client| client.send(message.clone()).is_ok());
    }
}

impl Sender for JsonSender {
    fn send_event(&mut self, event: &Event) {
        self.broadcast(&JsonMsg::from_event(event));
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        self.broadcast(&JsonMsg::from_snapshot(snapshot));
    }
}

pub fn publish_ws(profile: &Profile, subscribers: usize) -> DriveResult {
    let listener = TcpListener::bind(WS_ADDR).expect("bind ws");
    let mut clients = Vec::new();
    for _ in 0..subscribers {
        let stream = listener.accept().expect("accept").0;
        stream.set_nodelay(true).expect("nodelay");
        clients.push(tungstenite::accept(stream).expect("ws handshake"));
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut JsonSender { clients })
}

pub fn handle_json(stats: &mut SubStats, text: &str) {
    match serde_json::from_str::<JsonMsg>(text) {
        Ok(JsonMsg::Quote { send_ns, .. }) => stats.on_event(crate::msg::KIND_QUOTE, send_ns),
        Ok(JsonMsg::Trade { send_ns, .. }) => stats.on_event(crate::msg::KIND_TRADE, send_ns),
        Ok(JsonMsg::Bar { send_ns, .. }) => stats.on_event(crate::msg::KIND_BAR, send_ns),
        Ok(JsonMsg::Snapshot { .. }) => stats.on_snapshot(),
        Ok(JsonMsg::End { send_ns }) => stats.on_event(crate::msg::KIND_END, send_ns),
        Err(err) => panic!("bad json: {err}"),
    }
}

pub fn subscribe_ws() -> SubStats {
    let url = format!("ws://{WS_ADDR}");
    let (mut ws, _) = connect_retry(|| {
        tungstenite::connect(url.as_str()).map_err(|err| std::io::Error::other(err.to_string()))
    });
    if let tungstenite::stream::MaybeTlsStream::Plain(stream) = ws.get_mut() {
        stream.set_nodelay(true).expect("nodelay");
        stream.set_read_timeout(Some(IDLE_TIMEOUT)).expect("timeout");
    }
    let mut stats = SubStats::new();
    while !stats.should_stop() {
        match ws.read() {
            Ok(Message::Text(text)) => handle_json(&mut stats, text.as_str()),
            Ok(_) => {}
            Err(tungstenite::Error::Io(err)) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(_) => break,
        }
    }
    stats
}
