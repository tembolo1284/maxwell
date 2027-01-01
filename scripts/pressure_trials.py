"""Repeated Linux trials of the release backpressure test binary."""
import json
import os
import platform
import sys
import time
from pathlib import Path
from statistics import median

names = "ingest work start finish a a_due b b_due".split()
n = 8_388_672


def trial(binary, folder, mode, rate, rep):
    case = f"{mode}/{rate}"
    path = folder / f"{rep}-{mode}-{rate}.log"
    args = [binary, "--exact", "sustained::long_trial", "--nocapture", "--test-threads=1"]
    allowed = sorted(os.sched_getaffinity(0))
    with path.open("xb") as log:
        actions = [(os.POSIX_SPAWN_DUP2, log.fileno(), fd) for fd in (1, 2)]
        start = time.monotonic_ns()
        pid = os.posix_spawn(binary, args, dict(os.environ, MAXWELL_TRIAL=case),
                             file_actions=actions)
        _, status, u = os.wait4(pid, 0)
        wall = time.monotonic_ns() - start
    lines = path.read_text().splitlines()
    if status or not any("test result: ok. 1 passed" in line for line in lines):
        raise RuntimeError(path)
    header, = [line.split() for line in lines if line.startswith("TRIAL ")]
    stall = mode == "stall"
    elapsed = int(header[4])
    if header != ["TRIAL", str(rate), str(stall).lower(), str(n), str(elapsed),
                  str(349527 * stall), str(2796224 * stall)] or elapsed <= 0:
        raise ValueError(header)
    metrics = {}
    for line in lines:
        if line.startswith("HIST "):
            _, index, raw = line.split(" ", 2)
            v = json.loads(raw)
            key = names[int(index)]
            if key in metrics or len(v) != 5 or v != sorted(v) or not 0 <= v[0] <= v[-1] <= elapsed:
                raise ValueError(line)
            metrics[key] = v
    expected = names if rate else ["ingest", "work", "a", "b"]
    if list(metrics) != expected:
        raise ValueError(path)
    pairs = [("ingest", "a"), ("a", "b"), ("ingest", "work")]
    if rate:
        pairs += [("start", "finish"), ("work", "finish"), ("a", "a_due"),
                  ("b", "b_due"), ("a_due", "b_due"), ("a_due", "finish")]
    for left, right in pairs:
        if any(x > y for x, y in zip(metrics[left], metrics[right])):
            raise ValueError((path, left, right))
    eps = n * 10**9 // elapsed
    print(rep, case, eps, "eps", u.ru_nivcsw, "involuntary", u.ru_maxrss, "KiB")
    return dict(rep=rep, case=case, cpus=allowed, elapsed_ns=elapsed, eps=eps,
                ns=metrics, process_ns=wall, cpu_s=u.ru_utime + u.ru_stime,
                voluntary=u.ru_nvcsw, involuntary=u.ru_nivcsw, peak_kib=u.ru_maxrss,
                minor=u.ru_minflt, major=u.ru_majflt, raw=path.name)


def main(binary, folder):
    folder.mkdir()
    rows = []
    cases = [("open", 0), ("stall", 0), ("open", 2000000), ("stall", 2000000)]
    for rep in range(1, 6):
        for mode, rate in cases if rep % 2 else reversed(cases):
            rows.append(trial(binary, folder, mode, rate, rep))
    report = dict(kernel=platform.release(), events=n, ranks=["p50", "p95", "p99", "p99.9", "max"],
                  trials=rows)
    (folder / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    print("CPUs", rows[0]["cpus"])
    print("case metric | p99 min/median/max | p99.9 median/max (us)")
    for mode, rate in cases:
        case = f"{mode}/{rate}"
        group = [r for r in rows if r["case"] == case]
        print(case, "median eps", median(r["eps"] for r in group))
        for key in group[0]["ns"]:
            a, b = [[r["ns"][key][i] for r in group] for i in (2, 3)]
            print(case, key, *(v / 1000 for v in (min(a), median(a), max(a), median(b), max(b))))


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
