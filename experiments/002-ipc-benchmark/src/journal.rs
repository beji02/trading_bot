use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::frame::{self, TailParser};
use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::ready;
use crate::stats::SubStats;

const POLL: Duration = Duration::from_millis(1);

pub fn journal_path() -> PathBuf {
    std::env::temp_dir().join("ipcbench_journal.bin")
}

struct JournalSender {
    file: File,
    frame: Vec<u8>,
}

impl Sender for JournalSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.file.write_all(&self.frame).expect("journal write");
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.file.write_all(&self.frame).expect("journal write");
    }
}

pub fn publish(profile: &Profile, subscribers: usize) -> DriveResult {
    let file = OpenOptions::new().create(true).truncate(true).write(true).open(journal_path()).expect("create journal");
    ready::wait(subscribers);
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut JournalSender { file, frame: Vec::with_capacity(8192) })
}

pub fn subscribe() -> SubStats {
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut file = loop {
        match File::open(journal_path()) {
            Ok(file) => break file,
            Err(err) if Instant::now() > deadline => panic!("open journal: {err}"),
            Err(_) => std::thread::sleep(Duration::from_millis(5)),
        }
    };
    ready::announce_once();
    let mut stats = SubStats::new();
    let mut parser = TailParser::new();
    let mut buf = vec![0u8; 1 << 20];
    while !stats.should_stop() {
        match file.read(&mut buf) {
            Ok(0) => std::thread::sleep(POLL),
            Ok(n) => parser.feed(&buf[..n], &mut stats),
            Err(_) => break,
        }
    }
    stats
}
