"""Kill and resume a managed subscriber on loopback, with no orders."""
import runpy
import signal
import socket
import struct
import subprocess
import sys
import tempfile
from pathlib import Path

helpers = runpy.run_path(str(Path(__file__).with_name("planck_restart.py")))
endpoint, ready, process = (helpers[x] for x in ("endpoint", "ready", "process"))


def verify(server, state, identity, session, changes):
    for line in server.stdout:
        if not line.startswith("status ") or "synchronized=true" not in line:
            continue
        f = dict(item.split("=", 1) for item in line.split()[1:])
        assert int(f["session"]) == session and int(f["transitions"]) == changes
        assert f["generation"] == identity["generation"] and f["resyncs"] == "1"
        assert f["events"] == f["rejected"] == "0" and f["next_expected"] == "1"
        magic, stream, sid, hi, lo, gen, epoch, _ = struct.unpack(
            "<8sIQQQQQI", (state / "floor").read_bytes())
        assert magic == b"MWFLOOR1" and stream == 0 and sid == session
        assert f"{hi:016x}{lo:016x}" == identity["history"]
        assert (str(gen), str(epoch)) == (identity["generation"], identity["epoch"])
        print(line.strip(), flush=True)
        return
    raise RuntimeError("subscriber stopped before synchronization")


def drill(binary, planck, root):
    state, journal = root / "subscriber", root / "journal"
    journal.mkdir()
    with socket.socket() as a, socket.socket() as b, \
            socket.socket(type=socket.SOCK_DGRAM) as c, socket.socket(type=socket.SOCK_DGRAM) as d:
        listen, recovery, retransmit, feed = map(endpoint, (a, b, c, d))
    market = ["--symbols", "1", "--band-ticks", "128", "--retransmit", retransmit]
    venue = [planck, "--listen", listen, "--feed", feed, "--recovery", recovery,
             *market, "--orders", "512", "--huge", "off", "--idle", "sleep",
             "--durable", "--journal", journal, "--identity"]
    server = [binary, "run", "--listen", feed, "--feed", "planck",
              "--tcp-recovery", recovery, *market, "--max-orders", "512",
              "--status-interval-ms", "100"]
    resume = [*server, "--resume-planck-floor", state]
    with process([*venue, "create"]) as v:
        first = ready(v, 1)
        with subprocess.Popen([*server, "--create-planck-floor", state],
                              stdout=subprocess.PIPE, text=True) as s:
            try:
                verify(s, state, first, 1, 0)
            finally:
                s.kill()
                assert s.wait(8) == -signal.SIGKILL
        with process(resume) as s:
            verify(s, state, first, 2, 0)
    with process([*venue, "resume"]) as v:
        second = ready(v, 2)
        assert first["history"] == second["history"] and first["epoch"] != second["epoch"]
        with process(resume) as s:
            verify(s, state, second, 4, 1)
    print("PASS Maxwell SIGKILL, same start, newer start, persisted identity")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, helpers["timeout"])
    signal.alarm(60)
    with tempfile.TemporaryDirectory() as temp:
        drill(sys.argv[1], sys.argv[2], Path(temp))
    signal.alarm(0)
