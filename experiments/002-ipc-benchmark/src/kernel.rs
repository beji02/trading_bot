use std::ffi::CString;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, ErrorKind, Write};
use std::net::{SocketAddr, UdpSocket};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use crate::frame::{self, handle_frame};
use crate::msg::{Event, Snapshot};
use crate::profile::{DriveResult, Profile, Sender, drive};
use crate::ready;
use crate::sock::BinarySender;
use crate::stats::SubStats;

const POLL: Duration = Duration::from_millis(100);
const MQ_DEPTH: libc::c_long = 10;
const MQ_MSG_SIZE: libc::c_long = 8192;

fn wait_for<T>(what: &str, mut attempt: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(value) = attempt() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

// ---------- UDP datagrams ----------

struct UdpSender {
    socket: UdpSocket,
    peers: Vec<SocketAddr>,
    frame: Vec<u8>,
}

impl UdpSender {
    fn send(&mut self) {
        for peer in &self.peers {
            let _ = self.socket.send_to(&self.frame, peer);
        }
    }
}

impl Sender for UdpSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.send();
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.send();
    }
}

pub fn publish_udp(profile: &Profile, subscribers: usize) -> DriveResult {
    let peers = ready::wait(subscribers);
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut UdpSender { socket, peers, frame: Vec::with_capacity(8192) })
}

pub fn subscribe_udp() -> SubStats {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind udp");
    ready::announce(&socket);
    socket.set_read_timeout(Some(POLL)).expect("timeout");
    let mut stats = SubStats::new();
    let mut buf = vec![0u8; 65_536];
    while !stats.should_stop() {
        match socket.recv(&mut buf) {
            Ok(n) => handle_frame(&mut stats, &buf[..n]),
            Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
            Err(_) => break,
        }
    }
    stats
}

// ---------- named pipes (FIFO) ----------

pub fn fifo_path(id: usize) -> PathBuf {
    std::env::temp_dir().join(format!("ipcbench_fifo_{id}"))
}

pub fn publish_fifo(profile: &Profile, subscribers: usize) -> DriveResult {
    let mut streams: Vec<Box<dyn Write>> = Vec::new();
    for id in 0..subscribers {
        let path = fifo_path(id);
        wait_for("fifo", || path.metadata().ok().filter(|m| m.file_type().is_fifo()));
        streams.push(Box::new(OpenOptions::new().write(true).open(&path).expect("open fifo")));
    }
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut BinarySender::new(streams))
}

pub fn subscribe_fifo(id: u32) -> SubStats {
    let path = fifo_path(id as usize);
    let _ = std::fs::remove_file(&path);
    let c_path = CString::new(path.as_os_str().as_bytes()).expect("path");
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo: {}", std::io::Error::last_os_error());
    let file = File::open(&path).expect("open fifo");
    let mut stats = SubStats::new();
    frame::read_stream(BufReader::with_capacity(1 << 16, file), &mut stats);
    let _ = std::fs::remove_file(&path);
    stats
}

// ---------- POSIX message queues ----------

fn mq_name(id: usize) -> CString {
    CString::new(format!("/ipcbench_{id}")).expect("name")
}

pub fn mq_cleanup(count: usize) {
    for id in 0..count {
        unsafe { libc::mq_unlink(mq_name(id).as_ptr()) };
    }
}

fn realtime_in(after: Duration) -> libc::timespec {
    let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    unsafe { libc::clock_gettime(libc::CLOCK_REALTIME, &mut ts) };
    let nanos = ts.tv_nsec as u64 + after.subsec_nanos() as u64;
    ts.tv_sec += after.as_secs() as libc::time_t + (nanos / 1_000_000_000) as libc::time_t;
    ts.tv_nsec = (nanos % 1_000_000_000) as _;
    ts
}

struct MqSender {
    queues: Vec<libc::mqd_t>,
    frame: Vec<u8>,
}

impl MqSender {
    fn send(&mut self) {
        let frame = &self.frame;
        self.queues.retain(|&queue| {
            let deadline = realtime_in(Duration::from_secs(1));
            unsafe { libc::mq_timedsend(queue, frame.as_ptr().cast(), frame.len(), 0, &deadline) == 0 }
        });
    }
}

impl Sender for MqSender {
    fn send_event(&mut self, event: &Event) {
        frame::event_frame(event, &mut self.frame);
        self.send();
    }

    fn send_snapshot(&mut self, snapshot: &Snapshot) {
        frame::snapshot_frame(snapshot, &mut self.frame);
        self.send();
    }
}

pub fn publish_mq(profile: &Profile, subscribers: usize) -> DriveResult {
    let queues = (0..subscribers)
        .map(|id| {
            let name = mq_name(id);
            wait_for("message queue", || {
                let queue = unsafe { libc::mq_open(name.as_ptr(), libc::O_WRONLY) };
                (queue != -1).then_some(queue)
            })
        })
        .collect();
    std::thread::sleep(Duration::from_millis(200));
    drive(profile, &mut MqSender { queues, frame: Vec::with_capacity(8192) })
}

pub fn subscribe_mq(id: u32) -> SubStats {
    let name = mq_name(id as usize);
    unsafe { libc::mq_unlink(name.as_ptr()) };
    let mut attr: libc::mq_attr = unsafe { std::mem::zeroed() };
    attr.mq_maxmsg = MQ_DEPTH;
    attr.mq_msgsize = MQ_MSG_SIZE;
    let flags = libc::O_CREAT | libc::O_EXCL | libc::O_RDONLY;
    let queue = unsafe { libc::mq_open(name.as_ptr(), flags, 0o600 as libc::mode_t, &attr as *const libc::mq_attr) };
    assert!(queue != -1, "mq_open: {}", std::io::Error::last_os_error());
    let mut stats = SubStats::new();
    let mut buf = vec![0u8; MQ_MSG_SIZE as usize];
    while !stats.should_stop() {
        let deadline = realtime_in(POLL);
        let n = unsafe {
            libc::mq_timedreceive(queue, buf.as_mut_ptr().cast(), buf.len(), std::ptr::null_mut(), &deadline)
        };
        if n >= 0 {
            handle_frame(&mut stats, &buf[..n as usize]);
            continue;
        }
        let err = std::io::Error::last_os_error();
        if !matches!(err.raw_os_error(), Some(libc::ETIMEDOUT | libc::EINTR)) {
            break;
        }
    }
    unsafe {
        libc::mq_close(queue);
        libc::mq_unlink(name.as_ptr());
    }
    stats
}
