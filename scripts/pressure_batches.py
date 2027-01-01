"""Run matched, unpaced release trials in separate Linux processes."""
import json
import os
import platform
import random
import subprocess
import sys
from pathlib import Path
from statistics import median

cases = dict(one=(1, 1), two=(2, 2), four=(4, 4), eight=(8, 8),
             sixteen=(16, 16), in8=(8, 1), out8=(1, 8))
cases.update({lane + size: (1, 1) for lane in "iab" for size in ("4", "64")})
test = "sustained::threaded::handoff::batches::sweep"


def validate(row, case):
    name, n, wall, widths, caps, sends, stats, ranks = row
    i, o = cases[case]
    expected = [16, 16, 16]
    if case != "one" and i == o == 1:
        expected["iab".index(case[0])] = int(case[1:])
    if (name, n, widths, caps) != (case, 131136, [i, o], expected) or wall <= 0:
        raise ValueError(case)
    if sends != [(n + w - 1) // w for w in (i, o, o)]:
        raise ValueError(sends)
    if len(stats) != 4 or any(len(s) != 5 or min(s) < 0 for s in stats):
        raise ValueError(stats)
    if len(ranks) != 9 or any(len(h) != 5 or sorted(h) != h or h[0] < 0 for h in ranks):
        raise ValueError(ranks)
    for first, last in [(0, 1), (3, 7), (4, 8), (5, 3), (6, 4)]:
        if any(x > y for x, y in zip(ranks[first], ranks[last])):
            raise ValueError((first, last))


def main(binary, target):
    rng = random.Random(29)
    rows = []
    for rep in range(1, 6):
        for case in rng.sample(list(cases), len(cases)):
            print(rep, case, flush=True)
            p = subprocess.run([binary, "--exact", test, "--nocapture"],
                               env=dict(os.environ, MAXWELL_BATCH=case), timeout=120,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            print(p.stdout, flush=True)
            p.check_returncode()
            row, = [json.loads(s[8:]) for s in p.stdout.splitlines() if s.startswith("BATCHED ")]
            validate(row, case)
            rows.append([rep, *row])
    report = dict(kernel=platform.release(), cpus=sorted(os.sched_getaffinity(0)),
                  seed=29, trials=rows)
    with target.open("x") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    base = {r[0]: r[3] for r in rows if r[1] == "one"}
    print("case | eps ratio wins/5 | p99.9 us input-fill ingress ingest A B A-hold B-hold A-done B-done | voluntary P O A B")
    for case in cases:
        part = [r for r in rows if r[1] == case]
        ratios = [base[r[0]] / r[3] for r in part]
        eps = median(round(r[2] * 1e9 / r[3]) for r in part)
        tail = [median(h[3] for h in col) / 1000 for col in zip(*(r[8] for r in part))]
        switches = [median(s[3] for s in col) for col in zip(*(r[7] for r in part))]
        print(case, eps, round(median(ratios), 3), sum(v > 1 for v in ratios),
              "|", *tail, "|", *switches)


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
