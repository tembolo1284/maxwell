"""Compare reader wait policies and the order of subscriber service."""
import itertools
import json
import os
import platform
import random
import subprocess
import sys
from pathlib import Path
from statistics import median

cases = list(itertools.product(("ab", "ba", "alt"), (8, 16), (0, 32, 256)))
test = "sustained::threaded::handoff::batches::dispatch::sweep"


def validate(row, case):
    order, width, polls, n, wall, groups, first, hits, stats, times = row
    if (order, width, polls) != case or n != 131136 or wall <= 0:
        raise ValueError(case)
    if groups != n // width or first != {"ab": groups, "ba": 0, "alt": groups // 2}[order]:
        raise ValueError((groups, first))
    if len(hits) != 2 or min(hits) < 0 or max(hits) > (groups if polls else 0):
        raise ValueError(hits)
    if len(stats) != 4 or any(len(s) != 5 or min(s) < 0 for s in stats):
        raise ValueError(stats)
    if len(times) != 6 or any(len(h) != 5 or sorted(h) != h or min(h) < 0 for h in times):
        raise ValueError(times)
    for lane in (0, 1):
        if any(a > b for a, b in zip(times[lane], times[lane+2])):
            raise ValueError(lane)


def main(binary, target):
    rng = random.Random(30)
    rows = {}
    for rep in range(1, 6):
        for case in rng.sample(cases, len(cases)):
            name = "/".join(map(str, case))
            print(rep, name, flush=True)
            p = subprocess.run([binary, "--exact", test, "--nocapture"], timeout=120,
                               env=dict(os.environ, MAXWELL_DISPATCH=name), text=True,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            print(p.stdout, flush=True)
            p.check_returncode()
            row, = [json.loads(s[9:]) for s in p.stdout.splitlines() if s.startswith("DISPATCH ")]
            validate(row, case)
            rows[rep, case] = row
    report = dict(kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)),
                  seed=30, trials=[[rep, *v] for (rep, _), v in rows.items()])
    with target.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print("order W polls | eps ratio cpu-ns/evt cores hits% | p99.9 us hold A B done A B send A B | voluntary A B")
    for case in cases:
        part = [rows[i, case] for i in range(1, 6)]
        ratios = [rows[i, (*case[:2], 0)][4]/r[4] for i, r in enumerate(part, 1)]
        cpu = [sum(s[0] for s in r[8]) for r in part]
        cores = median(t/r[4] for t, r in zip(cpu, part))
        hits = median(50*sum(r[7])/r[5] for r in part)
        tail = [median(h[3] for h in col)/1000 for col in zip(*(r[9] for r in part))]
        print(*case, "|", round(median(r[3]*1e9/r[4] for r in part)), round(median(ratios), 3),
              round(median(cpu)/131136), round(cores, 2), round(hits, 1), "|", *tail, "|",
              *(median(r[8][lane][3] for r in part) for lane in (2, 3)))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
