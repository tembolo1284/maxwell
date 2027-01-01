"""Run paired Linux affinity trials against the release backpressure test."""
import json
import os
import platform
import random
import runpy
import sys
from pathlib import Path
from statistics import median

trial = runpy.run_path(str(Path(__file__).with_name("pressure_trials.py")))["trial"]


def expand(mask):
    cpus = set()
    for part in mask.split(","):
        ends = part.split("-")
        cpus.update(range(int(ends[0]), int(ends[-1]) + 1))
    return cpus


def counters(line, expected):
    label, first, a, b, c, last, x, y, z = line.split()
    if label != "GUEST" or expand(first) != expected or expand(last) != expected:
        raise ValueError(line)
    delta = [int(v) - int(u) for u, v in ((a, x), (b, y), (c, z))]
    if min(delta) < 0:
        raise ValueError(line)
    return dict(zip(("run_ns", "wait_ns", "slices"), delta))


def main(binary, out):
    original = os.sched_getaffinity(0)
    masks = {"free": original, "cpu4": {4}, "cpu20": {20}}
    if not {4, 20} <= original:
        raise ValueError(original)
    out.mkdir()
    for name in masks:
        (out / name).mkdir()
    rows = []
    rng = random.Random(26)
    cases = [(mode, rate) for rate in (1000000, 2000000, 3000000) for mode in ("open", "stall")]
    os.environ["MAXWELL_SCHED"] = "1"
    try:
        for rep in range(1, 6):
            rng.shuffle(cases)
            for mode, rate in cases:
                order = list(masks)
                rng.shuffle(order)
                for name in order:
                    mask = masks[name]
                    os.sched_setaffinity(0, mask)
                    row = trial(binary, out / name, mode, rate, rep)
                    path = out / name / row["raw"]
                    line, = [s for s in path.read_text().splitlines() if s.startswith("GUEST ")]
                    row.update(placement=name, raw=str(path.relative_to(out)), **counters(line, mask))
                    rows.append(row)
    finally:
        os.sched_setaffinity(0, original)
    if len(rows) != 90 or os.sched_getaffinity(0) != original:
        raise RuntimeError("incomplete sweep")
    report = dict(kernel=platform.release(), events=8388672, seed=26,
                  ranks=["p50", "p95", "p99", "p99.9", "max"], trials=rows)
    (out / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("case placement | eps | p99.9 us start work B | paired start delta us | run ms wait ms | slices")
    for mode, rate in sorted(cases):
        group = [r for r in rows if r["case"] == f"{mode}/{rate}"]
        free = {r["rep"]: r["ns"]["start"][3] for r in group if r["placement"] == "free"}
        for name in masks:
            part = [r for r in group if r["placement"] == name]
            if sorted(r["rep"] for r in part) != [1, 2, 3, 4, 5]:
                raise ValueError(name)
            tail = [median(r["ns"][k][3] for r in part) / 1000 for k in ("start", "work", "b")]
            diff = median(r["ns"]["start"][3] - free[r["rep"]] for r in part)
            print(part[0]["case"], name, median(r["eps"] for r in part), *tail,
                  diff / 1000, round(median(r["run_ns"] for r in part) / 1e6, 3),
                  round(median(r["wait_ns"] for r in part) / 1e6, 3),
                  median(r["slices"] for r in part))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
