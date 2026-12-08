use std::time::{Duration, Instant};

use iceoryx2::prelude::*;
use iceoryx2::service::port_factory::{event, publish_subscribe};

use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::stats::SubStats;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wake {
    Poll(Duration),
    Spin,
    Event,
}
const SUBSCRIBER_BUFFER: usize = 16_384;

type EventService = publish_subscribe::PortFactory<ipc::Service, Event, ()>;
type SnapshotService = publish_subscribe::PortFactory<ipc::Service, Snapshot, ()>;

fn node() -> Node<ipc::Service> {
    NodeBuilder::new().create::<ipc::Service>().expect("iceoryx2 node")
}

fn events_service(node: &Node<ipc::Service>) -> EventService {
    node.service_builder(&"bench/v1/events".try_into().unwrap())
        .publish_subscribe::<Event>()
        .subscriber_max_buffer_size(SUBSCRIBER_BUFFER)
        .history_size(0)
        .max_subscribers(8)
        .max_publishers(1)
        .max_nodes(16)
        .enable_safe_overflow(true)
        .open_or_create()
        .expect("events service")
}

fn snapshot_service(node: &Node<ipc::Service>) -> SnapshotService {
    node.service_builder(&"bench/v1/snapshot".try_into().unwrap())
        .publish_subscribe::<Snapshot>()
        .subscriber_max_buffer_size(8)
        .history_size(1)
        .max_subscribers(8)
        .max_publishers(1)
        .max_nodes(16)
        .enable_safe_overflow(true)
        .open_or_create()
        .expect("snapshot service")
}

fn notify_service(node: &Node<ipc::Service>) -> event::PortFactory<ipc::Service> {
    node.service_builder(&"bench/v1/notify".try_into().unwrap())
        .event()
        .max_nodes(16)
        .open_or_create()
        .expect("notify service")
}

struct IceSender {
    events: iceoryx2::port::publisher::Publisher<ipc::Service, Event, ()>,
    snapshots: iceoryx2::port::publisher::Publisher<ipc::Service, Snapshot, ()>,
    notifier: Option<iceoryx2::port::notifier::Notifier<ipc::Service>>,
}

impl Sender for IceSender {
    fn send_event(&mut self, event: &Event) {
        let sample = self.events.loan_uninit().expect("loan event");
        sample.write_payload(*event).send().expect("send event");
        if let Some(notifier) = &self.notifier {
            notifier.notify().expect("notify");
        }
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        let sample = self.snapshots.loan_uninit().expect("loan snapshot");
        sample.write_payload(*snapshot).send().expect("send snapshot");
        if let Some(notifier) = &self.notifier {
            notifier.notify().expect("notify");
        }
    }
}

pub fn publish(wake: Wake, profile: &Profile, subscribers: usize) -> DriveResult {
    let node = node();
    let events = events_service(&node);
    let snapshots = snapshot_service(&node);
    let notifier = (wake == Wake::Event)
        .then(|| notify_service(&node).notifier_builder().create().expect("notifier"));
    let mut sender = IceSender {
        events: events.publisher_builder().create().expect("event publisher"),
        snapshots: snapshots.publisher_builder().create().expect("snapshot publisher"),
        notifier,
    };
    let deadline = Instant::now() + Duration::from_secs(15);
    while events.dynamic_config().number_of_subscribers() < subscribers && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut sender)
}

pub fn subscribe(wake: Wake) -> SubStats {
    let node = node();
    let listener = (wake == Wake::Event)
        .then(|| notify_service(&node).listener_builder().create().expect("listener"));
    let events = events_service(&node).subscriber_builder().create().expect("event subscriber");
    let snapshots = snapshot_service(&node).subscriber_builder().create().expect("snapshot subscriber");
    let mut stats = SubStats::new();
    loop {
        match wake {
            Wake::Poll(interval) => {
                if node.wait(interval).is_err() {
                    break;
                }
            }
            Wake::Spin => std::hint::spin_loop(),
            Wake::Event => {
                if let Some(listener) = &listener {
                    listener.timed_wait(|_| {}, Duration::from_millis(50)).expect("wait");
                }
            }
        }
        while let Some(sample) = events.receive().expect("receive event") {
            stats.on_raw_event(&sample);
        }
        while let Some(_sample) = snapshots.receive().expect("receive snapshot") {
            stats.on_snapshot();
        }
        if stats.should_stop() {
            break;
        }
    }
    stats
}
