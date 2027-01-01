"""Run the Linux release handoff test in isolated processes."""
import json
import os
import platform
import random
import subprocess
import sys
from pathlib import Path
from statistics import median

modes = "timed input readers block burst cap4 cap64 plain relay relay-block pin".split()
pins = [4, 12, 20, 28]
test = "sustained::threaded::handoff::matrix"


def validate(row, mode):
    label, n, wall, stats, hits, times = row
    if (label, n) != (mode, 131136) or wall <= 0:
        raise ValueError(mode)
    if len(stats) != 4 or any(len(s) != 5 or min(s) < 0 for s in stats):
        raise ValueError(stats)
    if len(hits) != 3 or min(hits) < 0 or max(hits) > n - (n + 15) // 16:
        raise ValueError(hits)
    if mode != "burst" and any(hits):
        raise ValueError(hits)
    if len(times) != 4:
        raise ValueError(times)
    for j, h in enumerate(times):
        missing = mode == "plain" or (j == 1 and mode.startswith("relay"))
        if len(h) != (0 if missing else 5) or sorted(h) != h:
            raise ValueError(h)


def main(binary, target):
    cpus = sorted(os.sched_getaffinity(0))
    topology = [(Path(f"/sys/devices/system/cpu/cpu{i}/topology") /
                 "thread_siblings_list").read_text().strip() for i in pins]
    if not set(pins).issubset(cpus) or len(set(topology)) != 4:
        raise ValueError((cpus, topology))
    rng = random.Random(28)
    rows = []
    for rep in range(1, 4):
        for mode in rng.sample(modes, len(modes)):
            print(rep, mode, flush=True)
            env = dict(os.environ, MAXWELL_HANDOFF=mode, MAXWELL_CPUS=",".join(map(str, pins)))
            result = subprocess.run([binary, "--exact", test, "--nocapture"], env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                    timeout=90, text=True)
            print(result.stdout, flush=True)
            result.check_returncode()
            row, = [json.loads(s[8:]) for s in result.stdout.splitlines() if s.startswith("HANDOFF ")]
            validate(row, mode)
            rows.append([rep, *row])
    report = dict(kernel=platform.release(), cpus=cpus, pins=pins, siblings=topology,
                  seed=28, trials=rows)
    with target.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print("case | median eps | paired speed ratio vs timed | p99.9 us ingress ingest A B | voluntary switches P O A B")
    base = {r[0]: r[3] for r in rows if r[1] == "timed"}
    for mode in modes:
        part = [r for r in rows if r[1] == mode]
        eps = median(round(r[2]*1e9/r[3]) for r in part)
        ratio = median(base[r[0]]/r[3] for r in part)
        tail = [median(h[3] for h in hs)/1000 if hs[0] else "-"
                for hs in zip(*(r[6] for r in part))]
        switches = [median(s[3] for s in group) for group in zip(*(r[4] for r in part))]
        print(mode, eps, round(ratio, 3), *tail, *switches)
    print("Burst hits I A B", [r[5] for r in rows if r[1] == "burst"])


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
