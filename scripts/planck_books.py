"""Compare two-symbol books against the matching engine. Disposable loopback only."""
import re
import runpy
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path

helpers = runpy.run_path(str(Path(__file__).with_name("planck_restart.py")))
endpoint, ready, process = (helpers[x] for x in ("endpoint", "ready", "process"))


def equal(got, want):
    if got != want:
        raise ValueError(f"got {got!r}, expected {want!r}")


def read_book(path):
    header, *lines = path.read_text("ascii").splitlines()
    equal(header, "instrument_id,order_id,side,price_ticks,remaining_quantity")
    book = {}
    for line in lines:
        match = re.fullmatch(r"([12]),([1-9][0-9]*),(BUY|SELL),([0-9]+),([1-9][0-9]*)", line)
        if not match or int(match[2]) in book:
            raise ValueError(f"invalid or duplicate order in {path}: {line}")
        book[int(match[2])] = (int(match[1]), match[3], int(match[4]), int(match[5]))
    return book


def levels(book):
    result = {}
    for symbol, side, price, qty in book.values():
        key = symbol, side, price
        result[key] = result.get(key, 0) + qty
    return result


def compare(root, expected, *names):
    for name in names:
        book = read_book(root / (name + ".csv"))
        equal(levels(book), levels(expected))
        equal(book, expected)
    print("MATCH", *names, "orders", len(expected), "levels", len(levels(expected)),
          "quantity", sum(levels(expected).values()), flush=True)


def report(client, pattern):
    for line in client.stdout:
        if line.startswith("  round trip"):
            continue
        m = re.match(pattern, line)
        if not m:
            raise RuntimeError((pattern, line))
        return m
    raise RuntimeError("missing " + pattern)


def order(client, command):
    client.stdin.write(command + "\n")
    client.stdin.flush()
    return int(report(client, r"accepted client_order_id=\d+ order_id=(\d+) ")[1])


def cancel(client, oid, qty):
    client.stdin.write(f"cancel {oid}\n")
    client.stdin.flush()
    report(client, f"canceled order_id={oid} qty={qty} reason=requested ")


def sync(server, gen, session, cursor, events, changes=0, require_packet=False):
    for line in server.stdout:
        if not line.startswith("status "):
            continue
        f = dict(item.split("=", 1) for item in line.split()[1:])
        if f["synchronized"] != "true" or int(f["generation"]) != gen:
            continue
        if int(f["next_expected"]) < cursor or int(f["events"]) < events:
            continue
        if require_packet and f["datagrams"] == "0":
            continue
        equal(f["venue_refusal"], "None")
        print(line.strip(), flush=True)
        keys = "session next_expected events transitions resyncs rejected retransmit_requests"
        equal(tuple(int(f[k]) for k in keys.split()),
              (session, cursor, events, changes, 1 + changes, 0, 0))
        return
    raise RuntimeError("Maxwell stopped before synchronization")


def stop(child):
    child.terminate()
    equal(child.wait(8), 0)


def drill(server, planck, client, root, stack):
    journal, floor = root / "journal", root / "floor"
    journal.mkdir()
    with socket.socket() as a, socket.socket() as b, \
            socket.socket(type=socket.SOCK_DGRAM) as c, socket.socket(type=socket.SOCK_DGRAM) as d:
        listen, recovery, retransmit, feed = map(endpoint, (a, b, c, d))
    market = ["--symbols", "2", "--band-ticks", "128", "--retransmit", retransmit]

    def start(gen):
        v = stack.enter_context(process([
            planck, "--listen", listen, "--feed", feed, "--recovery", recovery,
            *market, "--orders", "512", "--huge", "off", "--idle", "sleep",
            "--durable", "--journal", journal, "--identity", "create" if gen == 1 else "resume",
            "--book-export", root / f"venue{gen}.csv"]))
        return v, ready(v, gen)

    def subscriber(name, mode="resume"):
        return process([server, "run", "--listen", feed, "--feed", "planck",
                        "--tcp-recovery", recovery, *market, "--max-orders", "512",
                        "--status-interval-ms", "100", f"--{mode}-planck-floor", floor,
                        "--book-export", root / (name + ".csv")])

    def trader(cid):
        child = stack.enter_context(subprocess.Popen(
            [client, "--connect", listen, "--client-id", str(cid)], text=True,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT))
        stack.callback(child.kill)
        report(child, f"logged in client_id={cid} ")
        return child

    # Stop the venue before disconnecting its clients. A disconnect cancels orders.
    v, first = start(1)
    with subscriber("live", "create") as s:
        sync(s, 1, 1, 1, 0)
        maker, taker = trader(7), trader(8)
        one = order(maker, "buy 1 10 50 day")
        expected = {
            one: (1, "BUY", 50, 7),
            order(maker, "buy 1 8 50 day"): (1, "BUY", 50, 8),
            order(maker, "buy 1 6 49 day"): (1, "BUY", 49, 6),
            order(maker, "sell 1 5 55 day"): (1, "SELL", 55, 5),
            order(maker, "sell 1 9 56 day"): (1, "SELL", 56, 9),
            order(maker, "buy 2 4 42 day"): (2, "BUY", 42, 4),
            order(maker, "sell 2 8 48 day"): (2, "SELL", 48, 8),
        }
        equal(len(expected), 7)
        cancel(maker, order(maker, "buy 2 3 41 day"), 3)
        order(taker, "sell 1 3 50 day")
        report(maker, f"executed order_id={one} qty=3 price=50 leaves=7 maker ")
        sync(s, 1, 1, 11, 10)
    with subscriber("snapshot") as s:
        # A snapshot alone cannot authorize diagnostic export. Wait for a heartbeat.
        sync(s, 1, 2, 11, 0, require_packet=True)
    with subscriber("reset") as s:
        sync(s, 1, 3, 11, 0)
        stop(v)
        compare(root, expected, "venue1", "live", "snapshot")
        v, second = start(2)
        equal(first["history"], second["history"])
        if first["epoch"] == second["epoch"]:
            raise RuntimeError("epoch reused")
        # Startup replays ten events and cancels all seven old orders.
        sync(s, 2, 4, 18, 17, 1)
    compare(root, {}, "reset")

    maker, taker = trader(9), trader(10)
    # Drain all four offline adds before Maxwell can bind the feed again.
    with socket.socket(type=socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", int(feed.split(":")[1])))
        sink.settimeout(5)
        first_bid = order(maker, "buy 2 3 52 day")
        buy = order(maker, "buy 2 12 52 day")
        sell = order(maker, "sell 2 4 58 day")
        gone = order(maker, "buy 1 9 47 day")
        cursor = 18
        while cursor < 22:
            seq, n, stream, version, _, hi, lo, gen, epoch = struct.unpack_from(
                "<QHHHHQQQQ", sink.recv(2048))
            equal((seq, stream, version, gen), (cursor, 0, 5, 2))
            equal(f"{hi:016x}{lo:016x}", second["history"])
            equal(str(epoch), second["epoch"])
            cursor += n
        equal(cursor, 22)
    with subscriber("mixed") as s:
        # Four snapshot orders. Sweep two at the same price, then cancel and add.
        sync(s, 2, 5, 22, 0)
        order(taker, "sell 2 8 52 day")
        report(maker, f"executed order_id={first_bid} qty=3 price=52 leaves=0 maker ")
        report(maker, f"executed order_id={buy} qty=5 price=52 leaves=7 maker ")
        cancel(maker, gone, 9)
        fresh = order(maker, "buy 1 11 46 day")
        sync(s, 2, 5, 26, 4)
    stop(v)
    final = {buy: (2, "BUY", 52, 7), sell: (2, "SELL", 58, 4), fresh: (1, "BUY", 46, 11)}
    equal(len(final), 3)
    compare(root, final, "venue2", "mixed")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, helpers["timeout"])
    signal.alarm(60)
    _, server, planck, client, destination = sys.argv
    out = Path(destination)
    out.mkdir(mode=0o700)
    with tempfile.TemporaryDirectory() as temp:
        with ExitStack() as stack:
            drill(server, planck, client, Path(temp), stack)
        for file in Path(temp).glob("*.csv"):
            shutil.copyfile(file, out / file.name)
    signal.alarm(0)
    print("PASS populated books, subscriber resume, venue reset, snapshot plus live updates")
