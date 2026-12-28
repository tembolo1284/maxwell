"""Read-only clock comparisons. Every sign is local minus reference."""
import http.client
import json
import platform
import select
import socket
import subprocess
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

MS = 1_000_000
SEC = 1000 * MS
HOST = "api.coinbase.com"


def bounds(start, end, elapsed, received, sent, pad):
    if not 0 < elapsed <= 5 * SEC or end < start or abs(end-start-elapsed) >= 10*MS:
        raise ValueError("unreliable local interval")
    if sent < received or sent-received > end-start + 2*pad:
        raise ValueError("invalid server interval")
    return start-received-pad, end-sent+pad


def verdict(low, high):
    if low > high:
        return "conflict"
    if high <= -50*MS:
        return "behind"
    if low >= 50*MS:
        return "ahead"
    return "near" if max(abs(low), abs(high)) < 50*MS else "uncertain"


def measure(read, count, pad=MS):
    samples = []
    for i in range(count):
        if i:
            time.sleep(0.2)
        before = time.monotonic_ns()
        start = time.time_ns()
        received, sent = read(start)
        end = time.time_ns()
        dt = time.monotonic_ns() - before
        samples.append(bounds(start, end, dt, received, sent, pad))
    return max(x for x, _ in samples), min(y for _, y in samples)


def parse_time(body, age, cache):
    if len(body) > 4096 or age != "0" or cache.upper() not in ("", "DYNAMIC", "BYPASS", "MISS"):
        raise ValueError("suspect response")
    d = json.loads(body)
    ms = d["epochMillis"]
    if not isinstance(ms, str) or not ms.isascii() or not ms.isdecimal() or len(ms) != 13:
        raise ValueError("invalid milliseconds")
    sec = int(ms) // 1000
    if d["epochSeconds"] != str(sec) or d["iso"] != datetime.fromtimestamp(sec, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"):
        raise ValueError("inconsistent time")
    return int(ms) * MS


def coinbase():
    proxy = urllib.request.getproxies().get("https")
    if proxy and not urllib.request.proxy_bypass(HOST):
        url = urllib.parse.urlsplit(proxy)
        if url.scheme != "http" or url.username or not url.hostname:
            raise ValueError("unsupported proxy")
        c = http.client.HTTPSConnection(url.hostname, url.port or 80, timeout=5)
        c.set_tunnel(HOST, 443)
    else:
        c = http.client.HTTPSConnection(HOST, timeout=5)

    def read(_):
        c.request("GET", "/api/v3/brokerage/time", headers={"Cache-Control": "no-cache"})
        r = c.getresponse()
        if r.status != 200:
            raise ValueError("time service")
        t = parse_time(r.read(4097), r.getheader("Age", "0"), r.getheader("CF-Cache-Status", ""))
        return t, t

    try:
        c.connect()
        return measure(read, 3)
    finally:
        c.close()


def windows():
    command = "while ($null -ne [Console]::ReadLine()) { [Console]::WriteLine([DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()) }"
    p = subprocess.Popen(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)

    def read(_):
        p.stdin.write(b"time\n")
        p.stdin.flush()
        if not select.select([p.stdout], [], [], 5)[0]:
            raise TimeoutError
        ts = p.stdout.readline(32).strip()
        if len(ts) != 13 or not ts.isdigit():
            raise ValueError("Windows time")
        return (int(ts)*MS,)*2

    try:
        read(0)  # Exclude shell startup.
        return measure(read, 3, 16*MS)
    finally:
        p.stdin.close()
        try:
            p.wait(timeout=2)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
        p.stdout.close()


def ntp_reply(packet, origin, start):
    if (len(packet) != 48 or packet[0] >> 6 == 3 or packet[0] & 63 != 36
            or not 1 <= packet[1] <= 15 or packet[24:32] != origin):
        raise ValueError("invalid NTP reply")

    def stamp(i):
        raw = int.from_bytes(packet[i:i+8], "big")
        if not raw:
            raise ValueError("zero NTP timestamp")
        # Unfold the era relative to the echoed request timestamp.
        delta = (raw - int.from_bytes(origin, "big") + 2**63) % 2**64 - 2**63
        return start + delta * SEC // 2**32

    return stamp(32), stamp(40)


def google():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(2)
        s.connect(("time.google.com", 123))

        def read(start):
            ticks = ((start + 2208988800*SEC) << 32) // SEC
            origin = (ticks % 2**64).to_bytes(8, "big")
            s.send(b"\x23" + bytes(39) + origin)
            return ntp_reply(s.recv(512), origin, start)

        return measure(read, 1)


if __name__ == "__main__":
    for name, probe in [("coinbase", coinbase), ("windows", windows), ("google_ntp", google)]:
        if name == "windows" and "microsoft" not in platform.release().lower():
            print("CLOCK ref=windows status=not_wsl")
            continue
        try:
            lo, hi = probe()
            print(f"CLOCK ref={name} status={verdict(lo,hi)} low_ns={lo} high_ns={hi}")
        except (OSError, ValueError, TypeError, KeyError, http.client.HTTPException) as error:
            print(f"CLOCK ref={name} status=unavailable reason={type(error).__name__}")
