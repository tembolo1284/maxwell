"""Exercise the public options CLI offline with synthetic session times."""
import fcntl
import json
import select
from pathlib import Path
from struct import pack
import subprocess
import sys
import tempfile


def channel(row):
    return "ticker." + row["instrument_name"] + ".100ms"


def tape(rows, catalog=b""):
    ts = 1798640323000000000 if catalog else 0
    buf = bytearray(b"MOPT1" + pack(">QI", ts, len(catalog)) + catalog)
    t = 1798644300000

    def frame(obj):
        raw = json.dumps(obj, separators=(",", ":")).encode()
        buf.extend(pack(">QI", t * 1000000, len(raw)) + raw)

    for epoch, count in [(1, 3), (2, 512), (3, 512)]:
        t += 250
        frame(dict(jsonrpc="2.0", id=epoch, testnet=False, usOut=t * 1000,
                   result=list(map(channel, reversed(rows)))))
        for k in range(count):
            t += 10
            q = dict(rows[k % len(rows)], timestamp=t)
            frame(dict(jsonrpc="2.0", method="subscription",
                       params=dict(channel=channel(q), data=q)))
        if epoch == 1:
            buf.extend(pack(">QI", (t + 10000) * 1000000, 0))
            t += 10000
            buf.extend(pack(">QI", t * 1000000, 0xffffffff))
    return bytes(buf) + b"DONE"


def main(binary, out):
    data = Path("crates/maxwell-coinbase/tests/data")
    rows = [json.loads(s)[1]["result"] for s in (data / "chain.jsonl").read_text().splitlines()]
    good = tape(rows)
    dest = out / "fixture.tape"
    with dest.open("xb") as f:
        f.write(good)

    def call(path, ok=True, mode="option-replay", sink=subprocess.PIPE):
        p = subprocess.run([binary, mode, path], stdout=sink, stderr=subprocess.PIPE, timeout=30)
        if (p.returncode == 0) != ok or p.returncode < 0 or b"panicked" in p.stderr:
            raise RuntimeError((p.returncode, p.stderr[-500:]))
        return p

    for name in ("demo", "replay"):
        p = call(dest)
        (out / (name + ".log")).write_bytes(p.stdout)
        (out / (name + "-timing.log")).write_bytes(p.stderr)
        lines = p.stdout.decode().splitlines()
        assert sum(s.startswith("UPDATE ") for s in lines) == 1027
        assert sum(s.startswith("EXPIRE 1 ") for s in lines) == 3
        for i in (1, 2, 3):
            assert f"RETIRED epoch={i} fresh=0" in lines
            if i > 1:
                assert f"COMPLETE epoch={i} updates=512 invalid=0 fresh=22" in lines
        assert lines[-1] == "RECOVERED sessions=2 records=1032"
    assert (out / "demo.log").read_bytes() == (out / "replay.log").read_bytes()
    call(dest, False, "option-drill")
    assert dest.read_bytes() == good
    with subprocess.Popen([binary, "option-replay", dest], stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, pipesize=4096) as slow:
        try:
            assert fcntl.fcntl(slow.stdout, fcntl.F_GETPIPE_SZ) < len(p.stdout)
            assert select.select([slow.stdout], [], [], 15)[0]
            try:
                slow.wait(timeout=0.2)
                raise RuntimeError("unexpected completion with paused reader")
            except subprocess.TimeoutExpired:
                pass
            drained, _ = slow.communicate(timeout=30)
            assert slow.returncode == 0 and drained == p.stdout
        finally:
            if slow.poll() is None:
                slow.kill()
    with open("/dev/full", "wb") as sink:
        call(dest, False, sink=sink)
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "sample"
        path.write_bytes(tape(rows[4:6], (data / "chain-extra.json").read_bytes()))
        assert call(path).stdout.count(b"invalid=0 fresh=2\n") == 2
        for bad in (good[:-1], good + b"x", good[:17] + pack(">QI", 1, 65537),
                    good[:17] + pack(">QI", 1, 0) * 8193,
                    good.replace(b'"testnet":false', b'"testnet":true', 1)):
            path.write_bytes(bad)
            call(path, False)
    print("PASS silence, loss, recovery, replay, catalog, limits, corruption, paused reader, sink, overwrite")
    print(lines[-1])


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
