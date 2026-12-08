use std::collections::HashSet;
use std::net::{SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

const READY_ADDR: &str = "127.0.0.1:47199";
const HELLO: &[u8] = b"ready";
const ACK: &[u8] = b"ack";

/// Subscriber side: repeat "ready" until the publisher acknowledges it.
/// `socket` is the one the publisher should send data to (UDP), or a throwaway one.
pub fn announce(socket: &UdpSocket) {
    socket.set_read_timeout(Some(Duration::from_millis(100))).expect("timeout");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut buf = [0u8; 16];
    while Instant::now() < deadline {
        let _ = socket.send_to(HELLO, READY_ADDR);
        if let Ok((n, _)) = socket.recv_from(&mut buf)
            && &buf[..n] == ACK
        {
            return;
        }
    }
    panic!("publisher never acknowledged ready");
}

pub fn announce_once() {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("bind ready socket");
    announce(&socket);
}

/// Publisher side: wait until `count` distinct subscribers said "ready"; returns their addresses.
pub fn wait(count: usize) -> Vec<SocketAddr> {
    let socket = UdpSocket::bind(READY_ADDR).expect("bind ready port");
    socket.set_read_timeout(Some(Duration::from_millis(100))).expect("timeout");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut seen = HashSet::new();
    let mut order = Vec::new();
    let mut buf = [0u8; 16];
    while seen.len() < count && Instant::now() < deadline {
        if let Ok((n, from)) = socket.recv_from(&mut buf)
            && &buf[..n] == HELLO
        {
            let _ = socket.send_to(ACK, from);
            if seen.insert(from) {
                order.push(from);
            }
        }
    }
    order
}
