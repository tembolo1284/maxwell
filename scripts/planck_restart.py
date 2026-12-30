"""Managed Planck restart on loopback. No clients or orders."""
import re
import signal
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path


def timeout(*_):
    raise TimeoutError("restart drill exceeded 60 seconds")


@contextmanager
def process(args):
    child = subprocess.Popen(args, text=True, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
        try:
            child.wait(8)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise
        if child.returncode:
            raise RuntimeError((args[0], child.returncode, child.stdout.read()[-800:]))


def ready(venue, generation):
    identity = None
    for line in venue.stdout:
        if line.startswith("identity "):
            identity = dict(x.split("=", 1) for x in line.split()[1:])
        if line.strip() == "ready":
            assert identity and int(identity["generation"]) == generation
            return identity
    raise RuntimeError("venue stopped before ready")


def synchronized(server, generation, session):
    for line in server.stdout:
        if not line.startswith("status "):
            continue
        fields = dict(x.split("=", 1) for x in line.split()[1:])
        if int(fields["generation"]) != generation or fields["synchronized"] != "true":
            continue
        assert int(fields["session"]) == session
        assert int(fields["transitions"]) == int(fields["resyncs"]) == session - 1
        assert fields["next_expected"] == "1"
        assert fields["events"] == fields["rejected"] == fields["retransmit_requests"] == "0"
        print(line.strip(), flush=True)
        return
    raise RuntimeError("Maxwell stopped before synchronization")


def endpoint(sock):
    sock.bind(("127.0.0.1", 0))
    return "127.0.0.1:" + str(sock.getsockname()[1])


def drill(binary, planck, journal):
    with socket.socket() as a, socket.socket() as b, socket.socket(type=socket.SOCK_DGRAM) as c:
        listen, recovery, retransmit = endpoint(a), endpoint(b), endpoint(c)
    market = ["--symbols", "1", "--band-ticks", "128"]
    with process([binary, "run", "--listen", "127.0.0.1:0", "--feed", "planck",
                  "--retransmit", retransmit, "--tcp-recovery", recovery, *market,
                  "--max-orders", "512", "--status-interval-ms", "100"]) as server:
        address = re.search(r"127\.0\.0\.1:\d+", server.stdout.readline()).group()
        args = [planck, "--listen", listen, "--feed", address, "--retransmit", retransmit,
                "--recovery", recovery, *market, "--orders", "512", "--huge", "off",
                "--idle", "sleep", "--durable", "--journal", journal, "--identity"]
        with process([*args, "create"]) as first:
            before = ready(first, 1)
            synchronized(server, 1, 1)
        session = 1
        with socket.socket(type=socket.SOCK_DGRAM) as sink:
            hidden = endpoint(sink)
            sink.settimeout(5)
            for gen in range(2, 8):
                delivered = gen in (2, 4, 7)
                config = list(args)
                if not delivered:
                    config[config.index("--feed") + 1] = hidden
                with process([*config, "resume"]) as venue:
                    after = ready(venue, gen)
                    assert before["history"] == after["history"] and before["epoch"] != after["epoch"]
                    if delivered:
                        session += 1
                        synchronized(server, gen, session)
                    else:
                        sink.recvfrom(2048)
                    before = after
    print("PASS generations 1, 2, 4, 7 and local sessions 1, 2, 3, 4")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, timeout)
    signal.alarm(60)
    with tempfile.TemporaryDirectory() as temp:
        journal = Path(temp) / "journal"
        journal.mkdir(mode=0o700)
        drill(sys.argv[1], sys.argv[2], journal)
    signal.alarm(0)
