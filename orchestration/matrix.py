#!/usr/bin/env python3
"""Run a reproducible, sequential benchmark matrix and summarize its cells."""
import argparse
import itertools
import json
import random
import statistics
import subprocess
import sys
from pathlib import Path

from run import IMAGES

STREAMS = (100, 1000, 10000, 50000)


def cases(brokers, repetitions, seed):
    order = random.Random(seed)
    planned = []
    for repeat in range(1, repetitions + 1):
        block = list(itertools.product(brokers, STREAMS))
        order.shuffle(block)
        planned.extend((repeat, broker, streams) for broker, streams in block)
    return planned


def spread(values):
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def summarize(rows):
    cells = {}
    for row in rows:
        cells.setdefault((row["broker"], row["streams"]), []).append(row)
    report = []
    for (broker, streams), attempts in sorted(cells.items()):
        good = [r for r in attempts if "result" in r and "error" not in r and "cleanup_errors" not in r]
        cell = {"broker": broker, "streams": streams, "successful": len(good),
                "failed": len(attempts) - len(good)}
        if good:
            for metric in ("events_per_second", "payload_mib_per_second"):
                cell[metric] = spread([r["result"][metric] for r in good])
            cell["ack_latency_ms"] = {p: spread([r["result"]["ack_latency_ms"][p] for r in good])
                                      for p in good[0]["result"]["ack_latency_ms"]}
            cell["cluster_cpu_cores"] = spread([sum(n["cpu_cores_average"] for n in r["resources"])
                                               for r in good])
            for metric in ("anon_mib", "charged_mib"):
                cell[f"max_node_steady_{metric}"] = spread(
                    [max(n["steady"][metric] for n in r["resources"]) for r in good])
            cell["max_node_peak_mib"] = spread([max(n["peak_mib"] for n in r["resources"]) for r in good])
        report.append(cell)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--brokers", nargs="+", choices=IMAGES, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261128)
    parser.add_argument("runner_args", nargs=argparse.REMAINDER,
                        help="run.py arguments following --")
    opts = parser.parse_args()
    if opts.repetitions < 1 or len(set(opts.brokers)) != len(opts.brokers):
        parser.error("use positive repetitions and distinct brokers")
    extra = opts.runner_args
    if extra and extra[0] == "--":
        extra = extra[1:]
    opts.out.mkdir(parents=True, exist_ok=False)
    planned = cases(opts.brokers, opts.repetitions, opts.seed)
    (opts.out / "plan.json").write_text(json.dumps({"cases": planned, "seed": opts.seed,
                                                   "runner_args": extra}, indent=2) + "\n")
    rows = []
    runner = Path(__file__).with_name("run.py")
    for repeat, broker, streams in planned:
        path = opts.out / f"{broker}-{streams}-r{repeat}.json"
        cmd = [sys.executable, str(runner), broker, "--streams", str(streams),
               "--seed", str(opts.seed), "--out", str(path), *extra]
        print(f"Starting {path.stem}", flush=True)
        result = subprocess.run(cmd)
        if not path.exists():
            row = {"broker": broker, "streams": streams, "error": f"runner exited {result.returncode}"}
            path.write_text(json.dumps(row, indent=2) + "\n")
        rows.append(json.loads(path.read_text()))
        (opts.out / "summary.json").write_text(json.dumps(summarize(rows), indent=2) + "\n")
    return int(any(r["failed"] for r in summarize(rows)))


if __name__ == "__main__":
    raise SystemExit(main())
