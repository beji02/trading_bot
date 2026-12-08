use std::collections::BTreeSet;
use std::time::Duration;

use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tracing::{debug, info, warn};

use crate::alpaca::env_var;
use crate::alpaca_wire::{Channels, ClientMsg, MarketEvent, ServerMsg};
use crate::clock::now_ns;
use crate::msg::{Symbol, Upstream};

pub const DEFAULT_STREAM_URL: &str = "wss://stream.data.alpaca.markets";

const AUTH_FAILED: u16 = 402;
const CONNECTION_LIMIT: u16 = 406;
const SYMBOL_LIMIT: u16 = 405;

#[derive(Debug, Clone)]
pub struct StreamConfig {
    pub url: String,
    pub key_id: String,
    pub secret_key: String,
    pub connect_timeout: Duration,
    pub auth_timeout: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    pub connection_limit_wait: Duration,
    pub idle_ping: Duration,
    pub pong_timeout: Duration,
}

impl StreamConfig {
    pub fn new(url: &str, key_id: &str, secret_key: &str) -> Self {
        Self {
            url: url.to_string(),
            key_id: key_id.to_string(),
            secret_key: secret_key.to_string(),
            connect_timeout: Duration::from_secs(10),
            auth_timeout: Duration::from_secs(10),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            connection_limit_wait: Duration::from_secs(60),
            idle_ping: Duration::from_secs(30),
            pong_timeout: Duration::from_secs(10),
        }
    }

    /// `feed` is the last part of the URL: `iex`, `sip` or `test`.
    pub fn from_env(feed: &str) -> Result<Self> {
        let base = std::env::var("APCA_STREAM_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_STREAM_URL.to_string());
        let url = format!("{}/v2/{feed}", base.trim_end_matches('/'));
        Ok(Self::new(&url, &env_var("APCA_API_KEY_ID")?, &env_var("APCA_API_SECRET_KEY")?))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamCommand {
    Subscribe(Vec<Symbol>),
    Unsubscribe(Vec<Symbol>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEvent {
    Upstream(Upstream),
    Subscribed(Vec<Symbol>),
    Rejected { symbols: Vec<Symbol>, code: u16, message: String },
    Batch(Vec<MarketEvent>),
}

enum Ended {
    Shutdown,
    AuthFailed,
    ConnectionLimit,
    Lost(String),
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

struct Stream {
    config: StreamConfig,
    commands: mpsc::Receiver<StreamCommand>,
    events: mpsc::Sender<StreamEvent>,
    wanted: BTreeSet<Symbol>,
}

/// Keeps one Alpaca stream connection alive until the command channel is closed.
pub async fn run(config: StreamConfig, commands: mpsc::Receiver<StreamCommand>, events: mpsc::Sender<StreamEvent>) {
    Stream { config, commands, events, wanted: BTreeSet::new() }.run().await
}

impl Stream {
    async fn run(&mut self) {
        let mut backoff = self.config.backoff_min;
        loop {
            if !self.emit(StreamEvent::Upstream(Upstream::Connecting)).await {
                return;
            }
            let mut reached_live = false;
            let wait = match self.connection(&mut reached_live).await {
                Ended::Shutdown => return,
                Ended::AuthFailed => {
                    warn!("Alpaca rejected the API keys; not retrying");
                    self.emit(StreamEvent::Upstream(Upstream::AuthFailed)).await;
                    self.idle_until_shutdown().await;
                    return;
                }
                Ended::ConnectionLimit => {
                    warn!(wait_secs = self.config.connection_limit_wait.as_secs(), "connection limit exceeded");
                    self.config.connection_limit_wait
                }
                Ended::Lost(reason) => {
                    if reached_live {
                        backoff = self.config.backoff_min;
                    }
                    warn!(%reason, wait_ms = backoff.as_millis() as u64, "stream lost, reconnecting");
                    let wait = backoff;
                    backoff = (backoff * 2).min(self.config.backoff_max);
                    wait
                }
            };
            if !self.emit(StreamEvent::Upstream(Upstream::Reconnecting)).await || !self.pause(wait).await {
                return;
            }
        }
    }

    async fn emit(&self, event: StreamEvent) -> bool {
        self.events.send(event).await.is_ok()
    }

    fn apply(&mut self, command: &StreamCommand) -> Vec<Symbol> {
        match command {
            StreamCommand::Subscribe(symbols) => symbols.iter().copied().filter(|s| self.wanted.insert(*s)).collect(),
            StreamCommand::Unsubscribe(symbols) => symbols.iter().copied().filter(|s| self.wanted.remove(s)).collect(),
        }
    }

    /// Waits while still accepting commands. Returns false on shutdown.
    async fn pause(&mut self, duration: Duration) -> bool {
        let until = Instant::now() + duration;
        loop {
            tokio::select! {
                _ = sleep_until(until) => return true,
                command = self.commands.recv() => match command {
                    Some(command) => { self.apply(&command); }
                    None => return false,
                },
            }
        }
    }

    async fn idle_until_shutdown(&mut self) {
        while let Some(command) = self.commands.recv().await {
            self.apply(&command);
        }
    }

    async fn connection(&mut self, reached_live: &mut bool) -> Ended {
        let mut ws = match timeout(self.config.connect_timeout, connect_async(self.config.url.as_str())).await {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(err)) => return Ended::Lost(format!("connect: {err}")),
            Err(_) => return Ended::Lost("connect timed out".into()),
        };
        if let Err(ended) = self.handshake(&mut ws).await {
            return ended;
        }
        let symbols: Vec<Symbol> = self.wanted.iter().copied().collect();
        if !symbols.is_empty()
            && let Err(ended) = send(&mut ws, &subscribe(&symbols, true)).await
        {
            return ended;
        }
        info!(url = %self.config.url, symbols = symbols.len(), "stream live");
        *reached_live = true;
        if !self.emit(StreamEvent::Upstream(Upstream::Live)).await {
            return Ended::Shutdown;
        }
        self.serve(&mut ws, symbols).await
    }

    async fn handshake(&mut self, ws: &mut Ws) -> Result<(), Ended> {
        let deadline = Instant::now() + self.config.auth_timeout;
        expect_success(ws, "connected", deadline).await?;
        let auth = ClientMsg::Auth { key: self.config.key_id.clone(), secret: self.config.secret_key.clone() };
        send(ws, &auth).await?;
        expect_success(ws, "authenticated", deadline).await
    }

    async fn serve(&mut self, ws: &mut Ws, mut pending: Vec<Symbol>) -> Ended {
        let mut last_heard = Instant::now();
        let mut ping_sent: Option<Instant> = None;
        loop {
            let deadline = match ping_sent {
                Some(at) => at + self.config.pong_timeout,
                None => last_heard + self.config.idle_ping,
            };
            tokio::select! {
                frame = ws.next() => {
                    last_heard = Instant::now();
                    ping_sent = None;
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            let recv_ns = now_ns();
                            if let Some(ended) = self.on_frame(text.as_str(), recv_ns, &mut pending).await {
                                return ended;
                            }
                        }
                        Some(Ok(Message::Close(_))) | None => return Ended::Lost("closed by server".into()),
                        Some(Ok(_)) => {}
                        Some(Err(err)) => return Ended::Lost(format!("read: {err}")),
                    }
                }
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        let _ = ws.close(None).await;
                        return Ended::Shutdown;
                    };
                    let changed = self.apply(&command);
                    if changed.is_empty() {
                        continue;
                    }
                    let is_subscribe = matches!(command, StreamCommand::Subscribe(_));
                    if is_subscribe {
                        pending = changed.clone();
                    }
                    if let Err(ended) = send(ws, &subscribe(&changed, is_subscribe)).await {
                        return ended;
                    }
                }
                _ = sleep_until(deadline) => {
                    if ping_sent.is_some() {
                        return Ended::Lost("no pong from server".into());
                    }
                    debug!("stream idle, sending ping");
                    if let Err(err) = ws.send(Message::Ping(Vec::new().into())).await {
                        return Ended::Lost(format!("ping: {err}"));
                    }
                    ping_sent = Some(Instant::now());
                }
            }
        }
    }

    async fn on_frame(&mut self, text: &str, recv_ns: i64, pending: &mut Vec<Symbol>) -> Option<Ended> {
        let messages: Vec<ServerMsg> = match serde_json::from_str(text) {
            Ok(messages) => messages,
            Err(err) => {
                warn!(%err, "unparseable frame from Alpaca");
                return None;
            }
        };
        let mut batch = Vec::with_capacity(messages.len());
        for message in messages {
            match message {
                ServerMsg::Subscription(channels) => {
                    let symbols = channels.data_symbols().iter().filter_map(|s| Symbol::new(s).ok()).collect();
                    pending.clear();
                    if !self.emit(StreamEvent::Subscribed(symbols)).await {
                        return Some(Ended::Shutdown);
                    }
                }
                ServerMsg::Error { code, msg } => {
                    warn!(code, %msg, "error from Alpaca");
                    match code {
                        AUTH_FAILED => return Some(Ended::AuthFailed),
                        CONNECTION_LIMIT => return Some(Ended::ConnectionLimit),
                        SYMBOL_LIMIT => {
                            let symbols = std::mem::take(pending);
                            for symbol in &symbols {
                                self.wanted.remove(symbol);
                            }
                            let rejected = StreamEvent::Rejected { symbols, code, message: msg };
                            if !self.emit(rejected).await {
                                return Some(Ended::Shutdown);
                            }
                        }
                        _ => {}
                    }
                }
                other => match other.into_event() {
                    Ok(Some(mut event)) => {
                        event.set_recv_ns(recv_ns);
                        batch.push(event);
                    }
                    Ok(None) => {}
                    Err(err) => warn!(%err, "skipping a message we can't convert"),
                },
            }
        }
        if !batch.is_empty() && !self.emit(StreamEvent::Batch(batch)).await {
            return Some(Ended::Shutdown);
        }
        None
    }
}

fn subscribe(symbols: &[Symbol], subscribe: bool) -> ClientMsg {
    let names: Vec<String> = symbols.iter().map(Symbol::to_string).collect();
    let channels = Channels::for_symbols(&names);
    if subscribe { ClientMsg::Subscribe(channels) } else { ClientMsg::Unsubscribe(channels) }
}

async fn send(ws: &mut Ws, message: &ClientMsg) -> Result<(), Ended> {
    let text = serde_json::to_string(message).expect("client messages always serialize");
    ws.send(Message::text(text)).await.map_err(|err| Ended::Lost(format!("send: {err}")))
}

async fn expect_success(ws: &mut Ws, expected: &str, deadline: Instant) -> Result<(), Ended> {
    loop {
        let frame = match tokio::time::timeout_at(deadline, ws.next()).await {
            Err(_) => return Err(Ended::Lost(format!("timed out waiting for '{expected}'"))),
            Ok(None) => return Err(Ended::Lost("closed during handshake".into())),
            Ok(Some(Err(err))) => return Err(Ended::Lost(format!("handshake: {err}"))),
            Ok(Some(Ok(frame))) => frame,
        };
        let Message::Text(text) = frame else { continue };
        let messages: Vec<ServerMsg> =
            serde_json::from_str(text.as_str()).map_err(|err| Ended::Lost(format!("handshake frame: {err}")))?;
        for message in messages {
            match message {
                ServerMsg::Success { msg } if msg == expected => return Ok(()),
                ServerMsg::Error { code: AUTH_FAILED, .. } => return Err(Ended::AuthFailed),
                ServerMsg::Error { code: CONNECTION_LIMIT, .. } => return Err(Ended::ConnectionLimit),
                ServerMsg::Error { code, msg } => return Err(Ended::Lost(format!("error {code}: {msg}"))),
                _ => {}
            }
        }
    }
}
