"""Block on all lanes. Compare transports within the same round, order and width."""
import itertools
import json
import os
import platform
import random
import subprocess
import sys
from pathlib import Path
from statistics import median

import pressure_dispatch as control

MODES = {"std": (0, 0, 0), "input": (1, 0, 0), "readers": (0, 1, 1), "all": (1, 1, 1)}
BLOCKS = list(itertools.product(("ab", "alt"), (8, 16)))
TEST = control.test.rsplit("::", 1)[0] + "::transports"


def parse(text, mode, order, width):
    def one(prefix):
        value, = [json.loads(line[len(prefix):]) for line in text.splitlines()
                  if line.startswith(prefix)]
        return value
    slots = one("RING_SLOTS ")
    if slots != [x * (16 // width) for x in MODES[mode]]:
        raise ValueError((mode, width, slots))
    row = one("DISPATCH ")
    control.validate(row, (order, width, 0))
    return slots, row


def compare(row, ref):
    if row[:4] != ref[:4]:
        raise ValueError("unpaired settings")
    def tail(r):
        return max(r[9][2][3], r[9][3][3])
    return ref[4] / row[4], tail(row), row[4] < ref[4] and tail(row) < tail(ref)


def main(binary, target):
    rng = random.Random(31)
    rows, trials = {}, []
    for rep in range(1, 6):
        for order, width in rng.sample(BLOCKS, len(BLOCKS)):
            for mode in rng.sample(list(MODES), len(MODES)):
                case = f"{mode}/{order}/{width}"
                print(rep, case, flush=True)
                p = subprocess.run([binary, "--exact", TEST, "--nocapture"], timeout=120,
                                   env=dict(os.environ, MAXWELL_RING=case), text=True,
                                   stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                print(p.stdout, flush=True)
                p.check_returncode()
                slots, row = parse(p.stdout, mode, order, width)
                rows[rep, order, width, mode] = row
                trials.append([rep, mode, slots, *row])
    if len(rows) != 80:
        raise ValueError("trial matrix")
    report = dict(kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)),
                  seed=31, trials=trials)
    with target.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print("order W mode | eps ratio both/5 CPU-ns/evt | p99.9 us done A B worse send A B | voluntary P O A B")
    for order, width in BLOCKS:
        for mode in MODES:
            part = [rows[i, order, width, mode] for i in range(1, 6)]
            pairs = [compare(r, rows[i, order, width, "std"]) for i, r in enumerate(part, 1)]
            tail = [median(r[9][k][3] for r in part)/1000 for k in range(2, 6)]
            print(order, width, mode, "|", round(median(r[3]*1e9/r[4] for r in part)),
                  round(median(x[0] for x in pairs), 3), sum(x[2] for x in pairs),
                  round(median(sum(s[0] for s in r[8])/r[3] for r in part)), "|",
                  *tail[:2], median(x[1] for x in pairs)/1000, *tail[2:], "|",
                  *(median(r[8][k][3] for r in part) for k in range(4)))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
