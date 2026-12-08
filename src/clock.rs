use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use chrono::Utc;
use rustix::time::{ClockId, clock_gettime};
use tokio::net::UdpSocket;
use tokio::time::{sleep, timeout};

pub const DEFAULT_NTP_SERVER: &str = "time.cloudflare.com:123";
pub const RECALIBRATE_EVERY: Duration = Duration::from_secs(300);
const RETRY_AFTER: Duration = Duration::from_secs(30);
const CALIBRATION_SAMPLES: usize = 8;
const CALIBRATION_TIMEOUT: Duration = Duration::from_secs(5);

const NTP_TO_UNIX_SECONDS: i64 = 2_208_988_800;
const NANOS_PER_SECOND: i64 = 1_000_000_000;
const PACKET_LEN: usize = 48;
const REPLY_TIMEOUT: Duration = Duration::from_secs(2);

const UNSET: i64 = i64::MIN;
static OFFSET_NS: AtomicI64 = AtomicI64::new(UNSET);
static ERROR_NS: AtomicI64 = AtomicI64::new(0);

/// Real time in UTC nanoseconds since 1970, for every timestamp this process makes:
/// the raw counter plus this process's calibration.
pub fn now_ns() -> i64 {
    raw_now_ns() + offset_ns()
}

/// What to add to the raw counter to get [`now_ns`]. Before the first calibration it is taken
/// from the system clock, once.
pub fn offset_ns() -> i64 {
    let offset = OFFSET_NS.load(Relaxed);
    if offset != UNSET {
        return offset;
    }
    let initial = system_now_ns() - raw_now_ns();
    match OFFSET_NS.compare_exchange(UNSET, initial, Relaxed, Relaxed) {
        Ok(_) => initial,
        Err(current) => current,
    }
}

/// How exact [`now_ns`] is: half the NTP round trip of the calibration in use, or 0 if never calibrated.
pub fn error_ns() -> i64 {
    ERROR_NS.load(Relaxed)
}

pub fn set_calibration(clock: CalibratedClock) {
    OFFSET_NS.store(clock.offset_ns, Relaxed);
    ERROR_NS.store((clock.round_trip_ns / 2).max(1), Relaxed);
}

/// The system clock (`CLOCK_REALTIME`, what `Utc::now()` reads). On WSL2 it swings by about 100 ms.
pub fn system_now_ns() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap_or(i64::MAX)
}

/// The machine's raw counter: nanoseconds since boot, never adjusted by NTP or the host.
pub fn raw_now_ns() -> i64 {
    let now = clock_gettime(ClockId::MonotonicRaw);
    now.tv_sec * NANOS_PER_SECOND + now.tv_nsec
}

/// Calibrates this process's clock now (waiting at most a few seconds), then keeps it calibrated
/// in the background: every 5 minutes, or every 30 s while the server can't be reached.
pub async fn keep_calibrated(server: String) {
    calibrate_process_clock(&server).await;
    tokio::spawn(async move {
        loop {
            sleep(if error_ns() > 0 { RECALIBRATE_EVERY } else { RETRY_AFTER }).await;
            calibrate_process_clock(&server).await;
        }
    });
}

async fn calibrate_process_clock(server: &str) {
    match timeout(CALIBRATION_TIMEOUT, calibrate(server, CALIBRATION_SAMPLES)).await {
        Ok(Ok(clock)) => {
            let moved_ns = (error_ns() > 0).then(|| clock.offset_ns - offset_ns());
            set_calibration(clock);
            tracing::info!(
                "clock calibrated against {server}: exact to ±{:.1} ms; the system clock is {:.1} ms behind real time{}",
                error_ns() as f64 / 1e6,
                (clock.now_ns() - system_now_ns()) as f64 / 1e6,
                moved_ns.map_or(String::new(), |moved| format!("; moved by {:.1} ms", moved as f64 / 1e6)),
            );
        }
        Ok(Err(err)) => tracing::warn!("clock calibration against {server} failed: {err:#}"),
        Err(_) => tracing::warn!("clock calibration against {server} timed out"),
    }
}

/// Real time (UTC, ns since 1970) computed from the raw counter: `raw counter + offset_ns`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CalibratedClock {
    pub offset_ns: i64,
    /// The calibration is exact to within half of this.
    pub round_trip_ns: i64,
}

impl CalibratedClock {
    pub fn now_ns(&self) -> i64 {
        raw_now_ns() + self.offset_ns
    }
}

/// Asks an NTP server `samples` times and keeps the answer with the shortest round trip.
pub async fn calibrate(server: &str, samples: usize) -> Result<CalibratedClock> {
    let socket = UdpSocket::bind("0.0.0.0:0").await.context("opening a UDP socket")?;
    socket.connect(server).await.with_context(|| format!("resolving {server}"))?;
    let mut best: Option<CalibratedClock> = None;
    let mut last_error = None;
    for _ in 0..samples.max(1) {
        match ask(&socket).await {
            Ok(sample) if best.is_none_or(|b| sample.round_trip_ns < b.round_trip_ns) => best = Some(sample),
            Ok(_) => {}
            Err(err) => last_error = Some(err),
        }
    }
    match (best, last_error) {
        (Some(best), _) => Ok(best),
        (None, Some(err)) => Err(err.context(format!("asking {server} for the time"))),
        (None, None) => bail!("no answer from {server}"),
    }
}

async fn ask(socket: &UdpSocket) -> Result<CalibratedClock> {
    let mut request = [0u8; PACKET_LEN];
    request[0] = 0x23;
    request[40..48].copy_from_slice(&to_ntp(system_now_ns()));
    let sent_ns = raw_now_ns();
    socket.send(&request).await?;
    let mut reply = [0u8; PACKET_LEN];
    let len = timeout(REPLY_TIMEOUT, socket.recv(&mut reply)).await.context("no reply within 2 s")??;
    let received_ns = raw_now_ns();
    if len < PACKET_LEN || reply[0] & 0x07 != 4 || reply[1] == 0 || reply[24..32] != request[40..48] {
        bail!("not a valid NTP reply");
    }
    let server_received_ns = from_ntp(&reply[32..40]);
    let server_sent_ns = from_ntp(&reply[40..48]);
    Ok(offset_from(sent_ns, server_received_ns, server_sent_ns, received_ns))
}

fn offset_from(sent_ns: i64, server_received_ns: i64, server_sent_ns: i64, received_ns: i64) -> CalibratedClock {
    CalibratedClock {
        offset_ns: ((server_received_ns - sent_ns) + (server_sent_ns - received_ns)) / 2,
        round_trip_ns: (received_ns - sent_ns) - (server_sent_ns - server_received_ns),
    }
}

fn to_ntp(unix_ns: i64) -> [u8; 8] {
    let seconds = unix_ns.div_euclid(NANOS_PER_SECOND) + NTP_TO_UNIX_SECONDS;
    let fraction = (unix_ns.rem_euclid(NANOS_PER_SECOND) << 32) / NANOS_PER_SECOND;
    let mut bytes = [0u8; 8];
    bytes[..4].copy_from_slice(&(seconds as u32).to_be_bytes());
    bytes[4..].copy_from_slice(&(fraction as u32).to_be_bytes());
    bytes
}

fn from_ntp(bytes: &[u8]) -> i64 {
    let seconds = i64::from(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]));
    let fraction = i64::from(u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]));
    (seconds - NTP_TO_UNIX_SECONDS) * NANOS_PER_SECOND + ((fraction * NANOS_PER_SECOND) >> 32)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ntp_timestamps_round_trip_to_the_nanosecond_or_so() {
        let unix_ns = 1_796_745_600_123_456_789;
        assert!((from_ntp(&to_ntp(unix_ns)) - unix_ns).abs() <= 1);
    }

    #[test]
    fn a_clock_behind_real_time_gives_a_positive_offset() {
        let ms = 1_000_000;
        // The local counter is 100 ms behind real time; 10 ms each way on the network; the server takes 1 ms.
        let sent = 1_000 * ms;
        let server_received = sent + 100 * ms + 10 * ms;
        let server_sent = server_received + ms;
        let received = sent + 10 * ms + ms + 10 * ms;
        let offset = offset_from(sent, server_received, server_sent, received);
        assert_eq!(offset, CalibratedClock { offset_ns: 100 * ms, round_trip_ns: 20 * ms });
    }

    #[test]
    fn the_raw_counter_moves_forward() {
        let first = raw_now_ns();
        std::thread::sleep(Duration::from_millis(5));
        let elapsed = raw_now_ns() - first;
        assert!((5_000_000..1_000_000_000).contains(&elapsed), "{elapsed}");
    }

    #[tokio::test]
    #[ignore = "asks a public NTP server"]
    async fn a_public_server_calibrates_the_clock_to_real_time() {
        let clock = calibrate(DEFAULT_NTP_SERVER, 3).await.unwrap();
        assert!(clock.round_trip_ns > 0 && clock.round_trip_ns < 2_000_000_000, "{clock:?}");
        let wall_error_ns = (clock.now_ns() - system_now_ns()).abs();
        assert!(wall_error_ns < 5_000_000_000, "the calibrated clock is {wall_error_ns} ns from the wall clock");
    }
}
