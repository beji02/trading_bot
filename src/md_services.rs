use std::fmt::Debug;

use anyhow::{Result, anyhow};
use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::{event, publish_subscribe, request_response};

use crate::msg::{LiveBar, MdRequest, MdResponse, MdSnapshot, TopOfBook, Trade};

pub const DEFAULT_PREFIX: &str = "trading_bot/v1/md/alpaca";

pub const MAX_READERS: usize = 16;
const MAX_GATEWAYS: usize = 1;
const STREAM_BUFFER: usize = 4096;
const BARS_BUFFER: usize = 8192;
const MAX_REQUESTS_PER_READER: usize = 4;
/// A full day of 1-minute bars (04:00–20:00 is 960) plus the closing `End`, with room to spare.
pub const MAX_RESPONSES: usize = 1100;

pub type Ipc = ipc::Service;
pub type Stream<T> = publish_subscribe::PortFactory<Ipc, T, ()>;
pub type Commands = request_response::PortFactory<Ipc, MdRequest, (), MdResponse, ()>;
pub type Doorbell = event::PortFactory<Ipc>;

/// Every shared-memory service of one market data gateway. Gateway and readers open them with the
/// same settings, so either side can start first.
pub struct MdServices {
    pub top_of_book: Stream<TopOfBook>,
    pub trades: Stream<Trade>,
    pub bars: Stream<LiveBar>,
    pub snapshot: Stream<MdSnapshot>,
    pub cmd: Commands,
    /// Rung by the gateway after it publishes or answers something.
    pub notify: Doorbell,
    /// Rung by a reader after it sends a request.
    pub requests: Doorbell,
}

pub fn ice<E: Debug>(what: &'static str) -> impl FnOnce(E) -> anyhow::Error {
    move |err| anyhow!("{what}: {err:?}")
}

/// iceoryx2 logs to the console on its own; keep only its errors unless `IOX2_LOG_LEVEL` says otherwise.
pub fn quiet_iceoryx_logs() {
    set_log_level_from_env_or(LogLevel::Error);
}

pub fn create_node(name: &str) -> Result<Node<Ipc>> {
    let name: NodeName = name.try_into().map_err(ice("node name"))?;
    NodeBuilder::new().name(&name).create::<Ipc>().map_err(ice("creating iceoryx2 node"))
}

fn service_name(prefix: &str, leaf: &str) -> Result<ServiceName> {
    let full = format!("{prefix}/{leaf}");
    full.as_str().try_into().map_err(ice("service name"))
}

fn stream<T: Debug + ZeroCopySend>(node: &Node<Ipc>, prefix: &str, leaf: &str, buffer: usize, history: usize) -> Result<Stream<T>> {
    node.service_builder(&service_name(prefix, leaf)?)
        .publish_subscribe::<T>()
        .max_publishers(MAX_GATEWAYS)
        .max_subscribers(MAX_READERS)
        .subscriber_max_buffer_size(buffer)
        .history_size(history)
        .enable_safe_overflow(true)
        .open_or_create()
        .map_err(ice("opening a publish-subscribe service"))
}

fn doorbell(node: &Node<Ipc>, prefix: &str, leaf: &str, notifiers: usize, listeners: usize) -> Result<Doorbell> {
    node.service_builder(&service_name(prefix, leaf)?)
        .event()
        .max_notifiers(notifiers)
        .max_listeners(listeners)
        .open_or_create()
        .map_err(ice("opening an event service"))
}

impl MdServices {
    pub fn open(node: &Node<Ipc>, prefix: &str) -> Result<Self> {
        let cmd = node
            .service_builder(&service_name(prefix, "cmd")?)
            .request_response::<MdRequest, MdResponse>()
            .max_servers(MAX_GATEWAYS)
            .max_clients(MAX_READERS)
            .max_active_requests_per_client(MAX_REQUESTS_PER_READER)
            .max_response_buffer_size(MAX_RESPONSES)
            .open_or_create()
            .map_err(ice("opening the request-response service"))?;
        Ok(Self {
            top_of_book: stream(node, prefix, "top_of_book", STREAM_BUFFER, 0)?,
            trades: stream(node, prefix, "trades", STREAM_BUFFER, 0)?,
            bars: stream(node, prefix, "bars", BARS_BUFFER, 0)?,
            snapshot: stream(node, prefix, "snapshot", 2, 1)?,
            cmd,
            notify: doorbell(node, prefix, "notify", MAX_GATEWAYS + 1, MAX_READERS)?,
            requests: doorbell(node, prefix, "requests", MAX_READERS, MAX_GATEWAYS + 1)?,
        })
    }
}

// ---------- in-process doorbell ----------

pub type Local = local_threadsafe::Service;

/// Rings the doorbell of a thread that sleeps in a `WaitSet`. Cheap to clone and usable from any thread.
#[derive(Clone)]
pub struct WakeSender {
    notifier: std::sync::Arc<iceoryx2::port::notifier::Notifier<Local>>,
}

impl WakeSender {
    pub fn wake(&self) {
        if let Err(err) = self.notifier.notify() {
            tracing::warn!(?err, "could not wake the iceoryx2 thread");
        }
    }
}

/// The other end of a [`WakeSender`]; attach `listener` to the thread's `WaitSet`.
pub struct WakeReceiver {
    pub listener: iceoryx2::port::listener::Listener<Local>,
    _service: event::PortFactory<Local>,
    _node: Node<Local>,
}

impl WakeReceiver {
    /// Consumes the pending wake-ups so the doorbell can ring again.
    pub fn clear(&self) {
        let _ = self.listener.try_wait(|_| {});
    }
}

pub fn wake_pair() -> Result<(WakeSender, WakeReceiver)> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let node = NodeBuilder::new().create::<Local>().map_err(ice("creating in-process node"))?;
    let name = format!("wake/{}", NEXT.fetch_add(1, Ordering::Relaxed));
    let name: ServiceName = name.as_str().try_into().map_err(ice("service name"))?;
    let service = node.service_builder(&name).event().open_or_create().map_err(ice("in-process event"))?;
    let notifier = service.notifier_builder().create().map_err(ice("in-process notifier"))?;
    let listener = service.listener_builder().create().map_err(ice("in-process listener"))?;
    Ok((
        WakeSender { notifier: std::sync::Arc::new(notifier) },
        WakeReceiver { listener, _service: service, _node: node },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    #[test]
    fn wake_ends_cross_threads() {
        assert_send_sync::<WakeSender>();
        assert_send::<WakeReceiver>();
    }

    #[test]
    fn a_wake_from_another_thread_ends_the_wait() {
        quiet_iceoryx_logs();
        let (sender, receiver) = wake_pair().unwrap();
        let waitset = WaitSetBuilder::new().signal_handling_mode(SignalHandlingMode::Disabled).create::<Ipc>().unwrap();
        let guard = waitset.attach_notification(&receiver.listener).unwrap();
        let thread = std::thread::spawn(move || sender.wake());
        let mut woken = false;
        waitset
            .wait_and_process_once_with_timeout(
                |id| {
                    woken = id.has_event_from(&guard);
                    CallbackProgression::Continue
                },
                std::time::Duration::from_secs(5),
            )
            .unwrap();
        thread.join().unwrap();
        assert!(woken);
    }

    #[test]
    fn a_second_gateway_cannot_publish() {
        quiet_iceoryx_logs();
        let prefix = format!("trading_bot_test/{}/md_services", std::process::id());
        let node = create_node("md-services-test").unwrap();
        let services = MdServices::open(&node, &prefix).unwrap();
        let _first = services.top_of_book.publisher_builder().create().unwrap();
        assert!(services.top_of_book.publisher_builder().create().is_err());
        let _server = services.cmd.server_builder().create().unwrap();
        assert!(services.cmd.server_builder().create().is_err());
    }
}
