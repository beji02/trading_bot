use std::fs::{File, OpenOptions};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering, fence};
use std::time::{Duration, Instant};

use memmap2::{Mmap, MmapMut};

use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::ready;
use crate::stats::SubStats;

const EVENT_SLOTS: u64 = 16_384;
const SNAPSHOT_SLOTS: u64 = 8;
const EVENT_WORDS: usize = size_of::<Event>() / 8;
const SNAPSHOT_WORDS: usize = size_of::<Snapshot>() / 8;
const MAGIC: u64 = 0x6970_635f_7269_6e67;
const POLL: Duration = Duration::from_millis(1);

const _: () = assert!(size_of::<Event>().is_multiple_of(8) && size_of::<Snapshot>().is_multiple_of(8));

#[repr(C, align(128))]
struct Header {
    magic: AtomicU64,
    events_written: AtomicU64,
    snapshots_written: AtomicU64,
}

#[repr(C, align(128))]
struct EventSlot {
    version: AtomicU64,
    words: [AtomicU64; EVENT_WORDS],
}

#[repr(C, align(64))]
struct SnapshotSlot {
    version: AtomicU64,
    words: [AtomicU64; SNAPSHOT_WORDS],
}

#[repr(C)]
struct Ring {
    header: Header,
    events: [EventSlot; EVENT_SLOTS as usize],
    snapshots: [SnapshotSlot; SNAPSHOT_SLOTS as usize],
}

pub fn ring_path() -> PathBuf {
    PathBuf::from("/dev/shm/ipcbench_ring")
}

fn ring(bytes: &[u8]) -> &Ring {
    assert!(bytes.len() >= size_of::<Ring>());
    assert_eq!(bytes.as_ptr() as usize % align_of::<Ring>(), 0);
    unsafe { &*bytes.as_ptr().cast::<Ring>() }
}

fn write_slot(version: &AtomicU64, words: &[AtomicU64], src: &[u64], n: u64) {
    version.store(2 * n + 1, Ordering::Relaxed);
    fence(Ordering::Release);
    for (word, value) in words.iter().zip(src) {
        word.store(*value, Ordering::Relaxed);
    }
    version.store(2 * n + 2, Ordering::Release);
}

fn read_slot(version: &AtomicU64, words: &[AtomicU64], dst: &mut [u64], n: u64) -> bool {
    let expected = 2 * n + 2;
    if version.load(Ordering::Acquire) != expected {
        return false;
    }
    for (value, word) in dst.iter_mut().zip(words) {
        *value = word.load(Ordering::Relaxed);
    }
    fence(Ordering::Acquire);
    version.load(Ordering::Relaxed) == expected
}

struct RingSender<'a> {
    ring: &'a Ring,
    events: u64,
    snapshots: u64,
}

impl Sender for RingSender<'_> {
    fn send_event(&mut self, event: &Event) {
        let n = self.events;
        let slot = &self.ring.events[(n % EVENT_SLOTS) as usize];
        write_slot(&slot.version, &slot.words, &bytemuck::cast::<Event, [u64; EVENT_WORDS]>(*event), n);
        self.events = n + 1;
        self.ring.header.events_written.store(n + 1, Ordering::Release);
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        let n = self.snapshots;
        let slot = &self.ring.snapshots[(n % SNAPSHOT_SLOTS) as usize];
        let words: &[u64] = bytemuck::cast_slice(bytemuck::bytes_of(snapshot));
        write_slot(&slot.version, &slot.words, words, n);
        self.snapshots = n + 1;
        self.ring.header.snapshots_written.store(n + 1, Ordering::Release);
    }
}

pub fn publish(profile: &Profile, subscribers: usize) -> DriveResult {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(ring_path())
        .expect("create ring");
    file.set_len(size_of::<Ring>() as u64).expect("size ring");
    let map = unsafe { MmapMut::map_mut(&file) }.expect("map ring");
    let ring = ring(&map);
    ring.header.magic.store(MAGIC, Ordering::Release);
    ready::wait(subscribers);
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut RingSender { ring, events: 0, snapshots: 0 })
}

fn open_ring() -> Mmap {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        assert!(Instant::now() < deadline, "ring never appeared");
        let ready = File::open(ring_path())
            .ok()
            .filter(|file| file.metadata().map(|m| m.len() == size_of::<Ring>() as u64).unwrap_or(false))
            .and_then(|file| unsafe { Mmap::map(&file) }.ok())
            .filter(|map| ring(map).header.magic.load(Ordering::Acquire) == MAGIC);
        if let Some(map) = ready {
            return map;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub fn subscribe() -> SubStats {
    let map = open_ring();
    let ring = ring(&map);
    ready::announce_once();
    let mut stats = SubStats::new();
    let mut next = 0u64;
    let mut snapshots_seen = 0u64;
    let mut event_words = [0u64; EVENT_WORDS];
    let mut snapshot_words = vec![0u64; SNAPSHOT_WORDS];
    while !stats.should_stop() {
        let snapshots = ring.header.snapshots_written.load(Ordering::Acquire);
        if snapshots > snapshots_seen {
            let n = snapshots - 1;
            let slot = &ring.snapshots[(n % SNAPSHOT_SLOTS) as usize];
            if read_slot(&slot.version, &slot.words, &mut snapshot_words, n) {
                stats.on_snapshot();
            }
            snapshots_seen = snapshots;
        }
        loop {
            let head = ring.header.events_written.load(Ordering::Acquire);
            if next == head {
                break;
            }
            next = next.max(head.saturating_sub(EVENT_SLOTS));
            while next < head {
                let slot = &ring.events[(next % EVENT_SLOTS) as usize];
                if read_slot(&slot.version, &slot.words, &mut event_words, next) {
                    stats.on_raw_event(&bytemuck::cast::<[u64; EVENT_WORDS], Event>(event_words));
                }
                next += 1;
            }
        }
        std::thread::sleep(POLL);
    }
    stats
}
