use std::fmt;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use iceoryx2::pending_response::PendingResponse;
use iceoryx2::port::client::Client;
use iceoryx2::port::listener::Listener;
use iceoryx2::port::notifier::Notifier;
use iceoryx2::port::subscriber::Subscriber;
use iceoryx2::prelude::*;
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};

use crate::md_services::{DEFAULT_PREFIX, Ipc, MdServices, WakeReceiver, WakeSender, create_node, ice, wake_pair};
use crate::msg::{LiveBar, MdRequest, MdResponse, MdSnapshot, RequestKind, ResponseKind, Symbol, TopOfBook, Trade};

const UPDATE_BUFFER: usize = 65_536;

#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub prefix: String,
    /// iceoryx2 node name, shown by `iox2 node list`.
    pub name: String,
    /// No doorbell from the gateway for this long means it is gone (it rings at least every second).
    pub paused_after: Duration,
    pub request_timeout: Duration,
}

impl ClientConfig {
    pub fn new(name: &str) -> Self {
        Self {
            prefix: DEFAULT_PREFIX.to_string(),
            name: name.to_string(),
            paused_after: Duration::from_secs(3),
            request_timeout: Duration::from_secs(5),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Health {
    /// Snapshots arrive: the gateway process is up (Alpaca itself may still be down; see the snapshot).
    Live,
    /// No word from the gateway for `paused_after`: it crashed, hangs or was never started.
    Paused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamKind {
    TopOfBook,
    Trades,
    Bars,
}

#[derive(Debug, Clone, PartialEq)]
pub enum MdUpdate {
    Health(Health),
    Snapshot(Box<MdSnapshot>),
    TopOfBook(TopOfBook),
    Trade(Trade),
    Bar(LiveBar),
    /// Messages were lost (this reader was too slow); re-request what matters, e.g. today's bars.
    Gap { stream: StreamKind, missed: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
    GatewayNotRunning,
    Timeout,
    Rejected(String),
    Closed,
}

impl fmt::Display for RequestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RequestError::GatewayNotRunning => f.write_str("the md gateway is not running"),
            RequestError::Timeout => f.write_str("the md gateway did not answer in time"),
            RequestError::Rejected(message) => write!(f, "rejected: {message}"),
            RequestError::Closed => f.write_str("the md client has stopped"),
        }
    }
}

impl std::error::Error for RequestError {}

enum Command {
    Request { request: MdRequest, reply: oneshot::Sender<Result<Vec<MdResponse>, RequestError>> },
    Stop,
}

/// Sends requests to the gateway. Cheap to clone; usable from any task or thread.
#[derive(Clone)]
pub struct MdRequests {
    commands: std_mpsc::Sender<Command>,
    wake: WakeSender,
    timeout: Duration,
}

impl MdRequests {
    pub async fn add_symbol(&self, symbol: Symbol) -> Result<String, RequestError> {
        self.simple(RequestKind::AddSymbol, symbol).await
    }

    pub async fn remove_symbol(&self, symbol: Symbol) -> Result<String, RequestError> {
        self.simple(RequestKind::RemoveSymbol, symbol).await
    }

    /// Every 1-minute bar the gateway has for today: backfilled from REST and received live.
    pub async fn today_bars(&self, symbol: Symbol) -> Result<Vec<LiveBar>, RequestError> {
        let responses = self.call(MdRequest::new(RequestKind::TodayBars, symbol)).await?;
        Ok(responses.iter().filter(|r| r.kind.get() == Ok(ResponseKind::Bar)).map(|r| r.bar).collect())
    }

    async fn simple(&self, kind: RequestKind, symbol: Symbol) -> Result<String, RequestError> {
        let responses = self.call(MdRequest::new(kind, symbol)).await?;
        Ok(responses.last().map(|r| r.message().to_string()).unwrap_or_default())
    }

    async fn call(&self, request: MdRequest) -> Result<Vec<MdResponse>, RequestError> {
        let (reply, answer) = oneshot::channel();
        self.commands.send(Command::Request { request, reply }).map_err(|_| RequestError::Closed)?;
        self.wake.wake();
        let responses = tokio::time::timeout(self.timeout + Duration::from_secs(1), answer)
            .await
            .map_err(|_| RequestError::Timeout)?
            .map_err(|_| RequestError::Closed)??;
        match responses.last() {
            Some(last) if last.kind.get() == Ok(ResponseKind::Rejected) => Err(RequestError::Rejected(last.message().to_string())),
            _ => Ok(responses),
        }
    }
}

/// A reader of one market data gateway. Its iceoryx2 thread sleeps until the gateway rings the doorbell.
pub struct MdClient {
    pub updates: mpsc::Receiver<MdUpdate>,
    pub requests: MdRequests,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MdClient {
    pub fn start(config: ClientConfig) -> Result<Self> {
        let (updates_tx, updates) = mpsc::channel(UPDATE_BUFFER);
        let (commands_tx, commands) = std_mpsc::channel();
        let (wake, wake_rx) = wake_pair()?;
        let (ready_tx, ready_rx) = std_mpsc::channel();
        let timeout = config.request_timeout;
        let thread = std::thread::Builder::new()
            .name("md-client".into())
            .spawn(move || client_thread(config, updates_tx, commands, wake_rx, ready_tx))
            .context("starting the md client thread")?;
        ready_rx.recv().map_err(|_| anyhow!("the md client thread stopped during startup"))??;
        Ok(Self { updates, requests: MdRequests { commands: commands_tx, wake, timeout }, thread: Some(thread) })
    }
}

impl Drop for MdClient {
    fn drop(&mut self) {
        self.updates.close();
        let _ = self.requests.commands.send(Command::Stop);
        self.requests.wake.wake();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

// ---------- the iceoryx2 thread ----------

type Pending = PendingResponse<Ipc, MdRequest, (), MdResponse, ()>;

struct InFlight {
    pending: Pending,
    reply: oneshot::Sender<Result<Vec<MdResponse>, RequestError>>,
    responses: Vec<MdResponse>,
    deadline: Instant,
}

struct ReaderPorts {
    snapshot: Subscriber<Ipc, MdSnapshot, ()>,
    top_of_book: Subscriber<Ipc, TopOfBook, ()>,
    trades: Subscriber<Ipc, Trade, ()>,
    bars: Subscriber<Ipc, LiveBar, ()>,
    client: Client<Ipc, MdRequest, (), MdResponse, ()>,
    requests: Notifier<Ipc>,
}

impl ReaderPorts {
    /// The ports, plus the doorbell listener (kept apart: the WaitSet borrows it while the ports are used).
    fn new(node: &Node<Ipc>, prefix: &str) -> Result<(Self, Listener<Ipc>)> {
        let services = MdServices::open(node, prefix)?;
        let notify = services.notify.listener_builder().create().map_err(ice("notify listener"))?;
        let ports = Self {
            snapshot: services.snapshot.subscriber_builder().create().map_err(ice("snapshot subscriber"))?,
            top_of_book: services.top_of_book.subscriber_builder().create().map_err(ice("top_of_book subscriber"))?,
            trades: services.trades.subscriber_builder().create().map_err(ice("trades subscriber"))?,
            bars: services.bars.subscriber_builder().create().map_err(ice("bars subscriber"))?,
            client: services.cmd.client_builder().create().map_err(ice("cmd client"))?,
            requests: services.requests.notifier_builder().create().map_err(ice("requests notifier"))?,
        };
        Ok((ports, notify))
    }
}

struct Reader {
    ports: ReaderPorts,
    updates: mpsc::Sender<MdUpdate>,
    health: Option<Health>,
    gateway_started_ns: i64,
    last_seq: [u64; 3],
    in_flight: Vec<InFlight>,
    request_timeout: Duration,
}

fn client_thread(
    config: ClientConfig,
    updates: mpsc::Sender<MdUpdate>,
    commands: std_mpsc::Receiver<Command>,
    wake: WakeReceiver,
    ready: std_mpsc::Sender<Result<()>>,
) {
    let setup = create_node(&config.name).and_then(|node| Ok((ReaderPorts::new(&node, &config.prefix)?, node)));
    let ((ports, notify), _node) = match setup {
        Ok(ok) => ok,
        Err(err) => {
            let _ = ready.send(Err(err));
            return;
        }
    };
    let _ = ready.send(Ok(()));
    if let Err(err) = ports.requests.notify() {
        warn!(?err, "saying hello to the gateway failed");
    }
    let mut reader = Reader {
        ports,
        updates,
        health: None,
        gateway_started_ns: 0,
        last_seq: [0; 3],
        in_flight: Vec::new(),
        request_timeout: config.request_timeout,
    };
    if let Err(err) = reader.run(&config, &notify, &commands, &wake) {
        warn!("md client thread failed: {err:#}");
    }
    reader.fail_all(RequestError::Closed);
}

impl Reader {
    fn run(
        &mut self,
        config: &ClientConfig,
        notify: &Listener<Ipc>,
        commands: &std_mpsc::Receiver<Command>,
        wake: &WakeReceiver,
    ) -> Result<()> {
        let waitset = WaitSetBuilder::new()
            .signal_handling_mode(SignalHandlingMode::Disabled)
            .create::<Ipc>()
            .map_err(ice("creating the WaitSet"))?;
        let notify_guard =
            waitset.attach_deadline(notify, config.paused_after).map_err(ice("attaching the notify listener"))?;
        let wake_guard = waitset.attach_notification(&wake.listener).map_err(ice("attaching the wake listener"))?;

        let mut running = self.drain();
        while running {
            let result = waitset.wait_and_process_once(|id| {
                if id.has_event_from(&notify_guard) {
                    let _ = notify.try_wait(|_| {});
                    running &= self.drain();
                }
                if id.has_missed_deadline(&notify_guard) {
                    running &= self.set_health(Health::Paused);
                }
                if id.has_event_from(&wake_guard) {
                    wake.clear();
                    running &= self.take_commands(commands);
                }
                self.check_in_flight();
                running &= !self.updates.is_closed();
                if running { CallbackProgression::Continue } else { CallbackProgression::Stop }
            });
            if let Err(err) = result {
                return Err(anyhow!("WaitSet failed: {err:?}"));
            }
        }
        Ok(())
    }

    fn send(&self, update: MdUpdate) -> bool {
        self.updates.blocking_send(update).is_ok()
    }

    fn set_health(&mut self, health: Health) -> bool {
        if self.health == Some(health) {
            return true;
        }
        info!(?health, "md gateway");
        self.health = Some(health);
        self.send(MdUpdate::Health(health))
    }

    /// Reads everything new: the latest snapshot first, then the streams in order.
    fn drain(&mut self) -> bool {
        let mut latest = None;
        while let Ok(Some(sample)) = self.ports.snapshot.receive() {
            latest = Some(Box::new(*sample));
        }
        if let Some(snapshot) = latest {
            if snapshot.started_ns != self.gateway_started_ns {
                self.gateway_started_ns = snapshot.started_ns;
                self.last_seq = [0; 3];
            }
            if !self.set_health(Health::Live) || !self.send(MdUpdate::Snapshot(snapshot)) {
                return false;
            }
        }
        while let Ok(Some(sample)) = self.ports.top_of_book.receive() {
            let top = *sample;
            if !self.check_seq(StreamKind::TopOfBook, top.seq) || !self.send(MdUpdate::TopOfBook(top)) {
                return false;
            }
        }
        while let Ok(Some(sample)) = self.ports.trades.receive() {
            let trade = *sample;
            if !self.check_seq(StreamKind::Trades, trade.seq) || !self.send(MdUpdate::Trade(trade)) {
                return false;
            }
        }
        while let Ok(Some(sample)) = self.ports.bars.receive() {
            let bar = *sample;
            if !self.check_seq(StreamKind::Bars, bar.seq) || !self.send(MdUpdate::Bar(bar)) {
                return false;
            }
        }
        true
    }

    /// Reports a gap when sequence numbers jump. A smaller number means the gateway restarted: no gap.
    fn check_seq(&mut self, stream: StreamKind, seq: u64) -> bool {
        let last = std::mem::replace(&mut self.last_seq[stream as usize], seq);
        if last != 0 && seq > last + 1 {
            let missed = seq - last - 1;
            warn!(?stream, missed, "messages lost");
            return self.send(MdUpdate::Gap { stream, missed });
        }
        true
    }

    fn take_commands(&mut self, commands: &std_mpsc::Receiver<Command>) -> bool {
        loop {
            match commands.try_recv() {
                Ok(Command::Request { request, reply }) => self.start_request(request, reply),
                Ok(Command::Stop) | Err(std_mpsc::TryRecvError::Disconnected) => return false,
                Err(std_mpsc::TryRecvError::Empty) => return true,
            }
        }
    }

    fn start_request(&mut self, request: MdRequest, reply: oneshot::Sender<Result<Vec<MdResponse>, RequestError>>) {
        let pending = match self.ports.client.send_copy(request) {
            Ok(pending) if pending.number_of_server_connections() > 0 => pending,
            Ok(_) => {
                let _ = reply.send(Err(RequestError::GatewayNotRunning));
                return;
            }
            Err(err) => {
                warn!(?err, "sending a request failed");
                let _ = reply.send(Err(RequestError::GatewayNotRunning));
                return;
            }
        };
        if let Err(err) = self.ports.requests.notify() {
            warn!(?err, "ringing the gateway's doorbell failed");
        }
        let deadline = Instant::now() + self.request_timeout;
        self.in_flight.push(InFlight { pending, reply, responses: Vec::new(), deadline });
    }

    fn check_in_flight(&mut self) {
        let now = Instant::now();
        let mut index = 0;
        while index < self.in_flight.len() {
            let flight = &mut self.in_flight[index];
            let mut finished = false;
            while let Ok(Some(response)) = flight.pending.receive() {
                flight.responses.push(*response);
                if response.is_last() {
                    finished = true;
                    break;
                }
            }
            let outcome = if finished {
                Some(Ok(std::mem::take(&mut flight.responses)))
            } else if !flight.pending.is_connected() {
                Some(Err(RequestError::GatewayNotRunning))
            } else if now >= flight.deadline {
                Some(Err(RequestError::Timeout))
            } else {
                None
            };
            match outcome {
                Some(result) => {
                    let _ = self.in_flight.swap_remove(index).reply.send(result);
                }
                None => index += 1,
            }
        }
    }

    fn fail_all(&mut self, error: RequestError) {
        for flight in self.in_flight.drain(..) {
            let _ = flight.reply.send(Err(error.clone()));
        }
    }
}
