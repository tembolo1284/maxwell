"""Exercise managed Planck recovery during synthetic order flow on loopback."""
import runpy
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path

books = runpy.run_path(str(Path(__file__).with_name("planck_books.py")))
endpoint, ready, process, stop, equal, order, cancel, report, compare = (
    books[k] for k in "endpoint ready process stop equal order cancel report compare".split())
HEADER = struct.Struct("<QHHHHQQQQ")
ROUNDS = 2048
DEPTH = 64
TCP_ROUND, UDP_ROUND = ROUNDS // 4, ROUNDS * 3 // 4
TCP = DEPTH + TCP_ROUND * 9 // 2 + 1
UDP = DEPTH + UDP_ROUND * 9 // 2 + 2
TOTAL = DEPTH + ROUNDS * 9 // 2 + 2


def address(text):
    return "127.0.0.1", int(text.split(":")[1])


class Relay:
    """Pass original packets unchanged except for two one-event marker adds."""

    def __init__(self, sock, feed, repair, ident):
        self.sock, self.feed, self.repair = sock, address(feed), address(repair)
        self.ident = ident
        self.next = 1
        self.denied = []
        self.requested = self.repaired = 0
        self.lost = {}
        self.source = None

    def route(self, data, peer):
        seq, n, stream, version, pad, hi, lo, gen, epoch = HEADER.unpack_from(data)
        equal((stream, version, pad, gen), (0, 5, 0, 1))
        equal((f"{hi:016x}{lo:016x}", str(epoch)), (self.ident["history"], self.ident["epoch"]))
        if peer == self.feed:
            equal((len(data), n), (HEADER.size, 1))
            if seq == TCP and TCP in self.lost:
                self.denied.append(self.next)
                return None
            equal(seq, UDP)
            if UDP not in self.lost or self.requested >= 3:
                raise ValueError("unexpected UDP request")
            self.requested += 1
            return self.repair
        if peer == self.repair:
            if self.repaired >= self.requested:
                raise ValueError("unsolicited UDP reply")
            equal(data, self.lost[UDP])
            self.repaired += 1
            return self.feed
        self.source = self.source or peer
        equal((peer, seq), (self.source, self.next))
        self.next += n
        if n and seq in (TCP, UDP):
            equal(n, 1)
            self.lost[seq] = data
            return None
        return self.feed

    def pump(self, through):
        while self.next <= through:
            data, peer = self.sock.recvfrom(2048)
            destination = self.route(data, peer)
            if destination:
                equal(self.sock.sendto(data, destination), len(data))
        equal(self.next, through + 1)


def rows(path, prefix):
    return [dict(x.split("=", 1) for x in line[len(prefix):].split())
            for line in path.read_text().split("\n")[:-1] if line.startswith(prefix)]


def wait_for(server, log, cursor):
    until = time.monotonic() + 8
    while time.monotonic() < until and server.poll() is None:
        samples = rows(log, "status ")
        if samples and samples[-1]["synchronized"] == "true":
            current = int(samples[-1]["next_expected"])
            if current >= cursor:
                equal(current, cursor)
                return
        time.sleep(.025)
    raise RuntimeError(log.read_text()[-1200:])


def traffic(maker, taker, relay, pool):
    expected, queue = {}, []

    def add(sym, side, qty, px):
        oid = order(maker, f"{side} {sym} {qty} {px} day")
        if oid in expected:
            raise ValueError("duplicate live ID")
        expected[oid] = (sym, side.upper(), px, qty)
        return oid

    def quote(i):
        bid = i % 4 < 2
        tick = i // 4 % 8
        return add(1 + i % 2, "buy" if bid else "sell", 5 + i % 19,
                   40 + tick if bid else 60 + tick)

    start = time.monotonic()
    forwarding = pool.submit(relay.pump, TCP - 1)
    for i in range(DEPTH):
        queue.append(quote(i))
    count = DEPTH
    for i in range(ROUNDS):
        tick = time.monotonic()
        if forwarding.done():
            forwarding.result()
        if i in (TCP_ROUND, UDP_ROUND):
            # Flush prior traffic and isolate the marker in its own datagram.
            forwarding.result()
            if i == TCP_ROUND:
                marker = add(2, "sell", 23, 74)
            else:
                marker = add(1, "buy", 17, 36)
            count += 1
            relay.pump(count)
            sym, side, px, qty = expected[marker]
            msg = relay.lost[count][HEADER.size:]
            equal(struct.unpack("<HBBHBBQiIQ", msg)[:-1],
                  (32, 0x40, 0, sym, int(side == "SELL"), 0, marker, px, qty))
            forwarding = pool.submit(relay.pump, UDP - 1 if i == TCP_ROUND else TOTAL)
        slot = i % DEPTH
        old = queue[slot]
        cancel(maker, old, expected.pop(old)[3])
        queue[slot] = quote(DEPTH + i)
        sym = 1 + i % 2
        side, contra, px = ("buy", "sell", 53) if i % 4 < 2 else ("sell", "buy", 55)
        leaves = 2 if i % 8 in (0, 3, 5, 6) else 0
        oid = order(maker, f"{side} {sym} 7 {px} day")
        qty = 7 - leaves
        hit = order(taker, f"{contra} {sym} {qty} {px} day")
        report(taker, f"executed order_id={hit} qty={qty} price={px} leaves=0 taker ")
        report(maker, f"executed order_id={oid} qty={qty} price={px} leaves={leaves} maker ")
        if leaves:
            cancel(maker, oid, leaves)
        count += 4 + bool(leaves)
        time.sleep(max(0, tick + .0075 - time.monotonic()))
    forwarding.result()
    equal(count, TOTAL)
    equal(len(expected), DEPTH + 2)
    elapsed = time.monotonic() - start
    print(f"LOAD events={count} elapsed_s={elapsed:.3f} events_per_s={count / elapsed:.1f}")
    return expected


def check(fields, **want):
    for key, value in want.items():
        equal(fields[key], str(value))


def recovery(samples, relay):
    equal(set(relay.lost), {TCP, UDP})
    equal(len(relay.denied), 3)
    equal(relay.requested, relay.repaired)
    if not 1 <= relay.repaired <= 3:
        raise ValueError("missing UDP recovery")
    stalled = 0
    resumed = live = False
    for s in samples:
        check(s, rejected=0, venue_refusal="None", transitions=0)
        cursor = int(s["next_expected"])
        if s["synchronized"] == "false":
            if cursor == TCP and int(s["events"]) >= TCP:
                stalled = max(stalled, int(s["events"]) - TCP + 1)
            continue
        check(s, synchronized="true", session=1, generation=1)
        if cursor == TCP and int(s["events"]) >= TCP:
            raise ValueError("reported live across unresolved gap")
        if TCP < cursor <= UDP:
            check(s, retransmit_requests=3, resyncs=2)
            resumed = stalled > 0
        if UDP < cursor < TOTAL:
            check(s, resyncs=3)
            live = resumed
    if not live:
        raise ValueError("missing in-flight recovery evidence")
    check(samples[-1], synchronized="true", next_expected=TOTAL + 1, resyncs=3,
          retransmit_requests=3 + relay.requested, events=TOTAL - 2 + relay.repaired,
          duplicates=relay.repaired - 1)
    return stalled


def audit(log, venue_log, relay):
    stalled = recovery(rows(log, "status "), relay)
    summary = dict(line.split(": ", 1) for line in log.read_text().splitlines() if ": " in line)
    for key in ("Rejected datagrams", "Blocked events", "Foreign datagrams"):
        equal(summary[key], "0")
    equal(summary["Synchronized"], "true")
    equal(summary["Next upstream sequence"], str(TOTAL + 1))
    equal(summary["Resting orders"], str(DEPTH + 2))
    equal(summary["Books consistent"], "true")
    check(rows(venue_log, "stats engine ")[0], accepted=DEPTH + 3 * ROUNDS + 2,
          trades=ROUNDS, cancels=3 * ROUNDS // 2, rejected=0, disconnect_cancels=0,
          resting=DEPTH + 2)
    check(rows(venue_log, "stats gateway ")[0], rejected=0, unsent=0, protocol_errors=0,
          slow_consumers=0, duplicate_orders=0)
    check(rows(venue_log, "stats feed ")[0], messages=TOTAL, send_failures=0,
          retransmit_requests=relay.requested, retransmitted=relay.repaired, refused=0, limited=0)
    check(rows(venue_log, "stats recovery ")[0], made=2, snapshots=2, rejected=0, protocol_errors=0,
          timeouts=0, overruns=0, streams_lost=0, tee_dropped=0)
    check(rows(venue_log, "stats journal ")[0], failed=0, discarded=0)
    print(f"TCP missing={TCP} withheld={len(relay.denied)} later_events_observed={stalled}")
    print(f"UDP missing={UDP} byte_identical_replies={relay.repaired}")
    print(f"PLANCK trades={ROUNDS} cancels={3 * ROUNDS // 2} snapshots=2 next={TOTAL + 1}")


def drill(server, venue, client, out, root, stack):
    journal = root / "journal"
    journal.mkdir()
    sock = stack.enter_context(socket.socket(type=socket.SOCK_DGRAM))
    proxy = endpoint(sock)
    sock.settimeout(5)
    with socket.socket() as a, socket.socket() as b, \
            socket.socket(type=socket.SOCK_DGRAM) as c, socket.socket(type=socket.SOCK_DGRAM) as d:
        listen, recovery, repair, feed = map(endpoint, (a, b, c, d))
    market = ["--symbols", "2", "--band-ticks", "128"]
    v = stack.enter_context(process([
        venue, "--listen", listen, "--feed", proxy, "--recovery", recovery,
        "--retransmit", repair, *market, "--orders", "512", "--huge", "off",
        "--idle", "sleep", "--durable", "--journal", journal, "--identity", "create",
        "--book-export", out / "venue.csv"]))
    relay = Relay(sock, feed, repair, ready(v, 1))

    def launch(args, stdout):
        p = stack.enter_context(subprocess.Popen(args, text=True, stdin=subprocess.PIPE,
                                                stdout=stdout, stderr=subprocess.STDOUT))
        stack.callback(p.kill)
        return p

    def trader(cid):
        p = launch([client, "--connect", listen, "--client-id", str(cid)], subprocess.PIPE)
        report(p, f"logged in client_id={cid} ")
        return p

    log = out / "server.log"
    with log.open("x") as stream:
        s = launch([server, "run", "--listen", feed, "--feed", "planck", "--producer", proxy,
                    "--retransmit", proxy, "--tcp-recovery", recovery, *market,
                    "--max-orders", "512", "--status-interval-ms", "50",
                    "--create-planck-floor", root / "floor", "--book-export", out / "maxwell.csv"],
                   stream)
    wait_for(s, log, 1)
    with ThreadPoolExecutor(1) as pool:
        expected = traffic(trader(7), trader(8), relay, pool)
    wait_for(s, log, TOTAL + 1)
    stop(s)
    stop(v)
    venue_log = out / "venue.log"
    venue_log.write_text(v.stdout.read())
    compare(out, expected, "venue", "maxwell")
    audit(log, venue_log, relay)


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, lambda *_: sys.exit("load drill timed out"))
    signal.alarm(600)
    _, server, venue, client, name = sys.argv
    out = Path(name)
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory() as temp, ExitStack() as stack:
        drill(server, venue, client, out, Path(temp), stack)
    signal.alarm(0)
    print("PASS active TCP and UDP recovery, exact Planck orders and levels")
