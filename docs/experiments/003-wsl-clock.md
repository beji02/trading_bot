# 003: The WSL2 clock

**Date:** 2026-12-08 · **Status:** done
**Decision:** make every timestamp from the raw counter (`CLOCK_MONOTONIC_RAW`) calibrated with NTP, not from the system clock, which swings by about 100 ms on this machine. The gateway calibrates and shares the calibration with readers through the snapshot.

## Question

`md-tail --latency` showed **negative** delays from the exchange to our gateway (about −40 to −80 ms). Every message carries two UTC timestamps: `ts_ns` from the exchange and `recv_ns` from our gateway (`Utc::now()`). A delay can only be negative if our clock is behind real time. How far behind is it, is it stable, and what can we trust instead?

## Setup

- 2026-12-08, Ubuntu 24.04.2 on WSL2 (kernel 6.6.87.1-microsoft-standard-WSL2), Intel Core Ultra 5 228V (8 cores), 15 GB RAM, Python 3.12.7.
- `experiments/003-wsl-clock/clock_drift.py` (standard library only) asks an NTP server for the time every 3 s. For each sample it computes two offsets with the usual NTP formula `((t2 − t1) + (t3 − t4)) / 2`:
  - against the **system clock** (`CLOCK_REALTIME`, what `Utc::now()` and `time.time()` read);
  - against the **raw counter** (`CLOCK_MONOTONIC_RAW`, nanoseconds since boot that neither NTP nor the host ever adjusts).

  Of 3 exchanges per sample it keeps the one with the shortest round trip, which has the smallest error.
- The run script also reads Linux's time service (`timedatectl`), the Windows clock (`w32tm`), and the TCP connect time to Alpaca's stream server.

## How to run

```bash
experiments/003-wsl-clock/run.sh      # about 2 minutes; output also in experiments/003-wsl-clock/out/
```

Needs internet access (NTP on UDP port 123 and HTTPS to Alpaca). Nothing to install.

## Method

- 20 samples, 3 s apart, against `time.cloudflare.com` (anycast, about 15 ms round trip from here). An NTP sample is exact to within half its round trip, so about ±8 ms.
- The raw counter's offset to real time should be constant (its rate error is a few parts per million). If it moves, it shows how much noise the measurement itself has.
- Alpaca's round trip bounds the real latency from below: a message cannot reach us faster than one way of that trip.

## Results

From the run on 2026-12-08 at 17:41 UTC (US market open):

| Clock | Range over 60 s | Swing | Std dev |
|---|---|---|---|
| System clock, behind real time by | +103.9 … +201.8 ms | 97.9 ms | 29.5 ms |
| Raw counter, change of its offset | −2.87 … +2.93 ms | 5.8 ms | 1.0 ms |

- The system clock runs slow by about 5 ms per second, then gets pulled back, in a cycle of about 30 s (earlier runs the same day: +103 to +178 ms). Something keeps adjusting it, most likely Hyper-V's time sync pulling it toward the Windows clock while Linux's NTP service pulls the other way.
- Linux's time service reported a steady +106 to +165 ms: it sees the error but cannot remove it.
- The Windows clock was 125 ms behind `time.windows.com`.
- The raw counter didn't move beyond the measurement noise.
- TCP connect to `stream.data.alpaca.markets` took 103–115 ms, so one way is about 52 ms. That's the floor for "exchange → gateway".

With the system clock, `md-tail --latency` gave exchange → gateway p50 values between −80 and −38 ms. Correcting once with a single NTP offset still gave p50 values from +18 to +98 ms within a minute, because the clock kept swinging after the measurement. With the calibrated raw counter (the decision below) every 10-second window gave **min 53–55 ms, p50 56–63 ms**, right at the network floor, and steady across the clock's swing.

## Decision

- `src/clock.rs` calibrates the raw counter against NTP: `real time = raw counter + offset`, with the offset from the best of 4 NTP exchanges, refreshed every 5 minutes.
- First version: `md-tail --latency` corrected each message as it arrived (`calibrated time − system time`, applied to `recv_ns` too). That gave the numbers above.
- Final version, the same day: the **gateway** makes every timestamp, `recv_ns` included, from the calibrated clock (`clock::now_ns()`) and publishes its calibration in the snapshot (`clock_offset_ns`, `clock_error_ns`). Readers compute `raw counter + clock_offset_ns` and get exactly the gateway's clock, so gateway → reader stays exact and stored ticks (M3) get correct receive times. See [md-gateway-process.md](../md-gateway-process.md#measuring-latency).

Revisit if the machine moves off WSL2 (on plain Linux with working NTP the system clock is usually within a millisecond or two), or if we need sub-millisecond exchange latency, which would need PTP or a GPS clock rather than internet NTP.

## Limits and open points

- Each recalibration (every 5 minutes) can move the offset by a few milliseconds, so timestamps can step by that much. The gateway logs how much it moved.
- For about a second after a recalibration, a reader still has the previous offset from the last snapshot, so its gateway → reader delay can be off by that same step.
- NTP over the internet is exact to within about ±8 ms here (half of a 15 ms round trip). Latencies are known to that precision, not better.
- Not tried: syncing the Windows clock (Settings → Time & language → Date & time → Sync now). It would probably move the centre of the swing, not stop it.
