"""Compares the system clock (CLOCK_REALTIME) and the raw counter (CLOCK_MONOTONIC_RAW) with an NTP server.

Prints one line per sample: how far the system clock is behind real time, and how much the raw
counter's offset to real time has moved since the first sample. Standard library only.
"""

import argparse
import socket
import statistics
import struct
import time

NTP_TO_UNIX = 2_208_988_800
RAW = time.CLOCK_MONOTONIC_RAW


def ask(sock: socket.socket, server: str) -> tuple[float, float, float]:
    """One NTP exchange: (system clock offset, raw counter offset, round trip), all in seconds."""
    request = bytearray(48)
    request[0] = 0x23
    raw1, wall1 = time.clock_gettime(RAW), time.time()
    sock.sendto(request, (server, 123))
    reply, _ = sock.recvfrom(48)
    raw4, wall4 = time.clock_gettime(RAW), time.time()

    def stamp(at: int) -> float:
        seconds, fraction = struct.unpack("!II", reply[at : at + 8])
        return seconds - NTP_TO_UNIX + fraction / 2**32

    t2, t3 = stamp(32), stamp(40)
    wall = ((t2 - wall1) + (t3 - wall4)) / 2
    raw = ((t2 - raw1) + (t3 - raw4)) / 2
    return wall, raw, (raw4 - raw1) - (t3 - t2)


def best_of(sock: socket.socket, server: str, tries: int) -> tuple[float, float, float]:
    return min((ask(sock, server) for _ in range(tries)), key=lambda sample: sample[2])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", default="time.cloudflare.com")
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--every", type=float, default=3.0, help="seconds between samples")
    parser.add_argument("--tries", type=int, default=3, help="NTP exchanges per sample; the shortest round trip wins")
    args = parser.parse_args()
    print(f"server {args.server}, {args.samples} samples every {args.every} s, best of {args.tries}")

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(3)
    start = time.clock_gettime(RAW)
    first_raw = None
    walls, raws = [], []
    for _ in range(args.samples):
        wall, raw, round_trip = best_of(sock, args.server, args.tries)
        first_raw = raw if first_raw is None else first_raw
        walls.append(wall * 1000)
        raws.append((raw - first_raw) * 1000)
        print(
            f"t+{time.clock_gettime(RAW) - start:6.1f} s   system clock behind by {wall * 1000:+7.1f} ms"
            f"   raw counter moved {raws[-1]:+6.2f} ms   round trip {round_trip * 1000:5.1f} ms"
        )
        time.sleep(args.every)
    print(
        f"system clock: {min(walls):+.1f} .. {max(walls):+.1f} ms (swing {max(walls) - min(walls):.1f} ms, "
        f"stdev {statistics.pstdev(walls):.1f})"
    )
    print(
        f"raw counter:  {min(raws):+.2f} .. {max(raws):+.2f} ms (swing {max(raws) - min(raws):.2f} ms, "
        f"stdev {statistics.pstdev(raws):.2f})"
    )


if __name__ == "__main__":
    main()
