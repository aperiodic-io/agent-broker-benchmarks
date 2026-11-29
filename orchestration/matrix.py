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


def cases(brokers, repetitions, seed, streams=STREAMS):
    order = random.Random(seed)
    planned = []
    for repeat in range(1, repetitions + 1):
        block = list(itertools.product(brokers, streams))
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
            if all("live" in r for r in good):
                cell["live"] = {
                    "send_to_delivery_p99_ms": spread([
                        max(c["send_to_delivery_ms"]["p99"] for c in r["live"]["copies"]) for r in good
                    ]),
                    "drain_seconds": spread([r["live"]["drain_seconds"] for r in good]),
                    "deliveries_per_second": spread([
                        sum(c["events"] for c in r["live"]["copies"])
                        / (r["result"]["seconds"] + r["live"]["drain_seconds"]) for r in good
                    ]),
                }
        report.append(cell)
    return report


def markdown(cells):
    header = ("Broker", "Streams", "Valid / attempted", "Events/s median [range]", "MiB/s", "p99 ms",
              "CPU cores cluster", "Max node anon MiB", "Max node charged MiB", "Max node peak MiB")
    live = any("live" in row for row in cells)
    if live:
        header += ("Live deliveries/s", "Worst subscriber p99 ms", "Drain s")
    lines = ["# Durable ingestion results", "",
             "Values are medians of valid runs. Node memory columns use the highest node in each run.",
             "", "| " + " | ".join(header) + " |",
             "| " + " | ".join(["---", *(["---:"] * (len(header) - 1))]) + " |"]
    for row in cells:
        good, failed = row["successful"], row["failed"]
        values = [row["broker"], f"{row['streams']:,}", f"{good} / {good + failed}"]
        if good:
            rate = row["events_per_second"]
            values.append(f"{rate['median']:,.0f} [{rate['min']:,.0f}–{rate['max']:,.0f}]")
            values.append(f"{row['payload_mib_per_second']['median']:.2f}")
            values.append(f"{row['ack_latency_ms']['p99']['median']:.2f}")
            values.extend(f"{row[key]['median']:.2f}" for key in (
                "cluster_cpu_cores", "max_node_steady_anon_mib",
                "max_node_steady_charged_mib", "max_node_peak_mib",
            ))
            if live:
                feed = row.get("live")
                values.extend(f"{feed[key]['median']:.2f}" if feed else "—" for key in (
                    "deliveries_per_second", "send_to_delivery_p99_ms", "drain_seconds",
                ))
        else:
            values.extend("—" for _ in header[3:])
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def save_plan(path, plan, resume):
    target = path / "plan.json"
    if resume:
        if json.loads(target.read_text()) != plan:
            raise ValueError("resume requires the original plan")
        return
    path.mkdir(parents=True, exist_ok=False)
    target.write_text(json.dumps(plan, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--brokers", nargs="+", choices=IMAGES, required=True)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--seed", type=int, default=20261128)
    parser.add_argument("--streams", type=int, nargs="+", choices=STREAMS, default=STREAMS)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("runner_args", nargs=argparse.REMAINDER,
                        help="run.py arguments following --")
    opts = parser.parse_args()
    if opts.repetitions < 1 or len(set(opts.brokers)) != len(opts.brokers) or len(set(opts.streams)) != len(opts.streams):
        parser.error("use positive repetitions, distinct brokers and distinct stream counts")
    extra = opts.runner_args
    if extra and extra[0] == "--":
        extra = extra[1:]
    planned = cases(opts.brokers, opts.repetitions, opts.seed, opts.streams)
    source = subprocess.run(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"],
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    save_plan(opts.out, {"cases": [list(c) for c in planned], "seed": opts.seed, "runner_args": extra,
                        "source_revision": source.stdout.strip() if source.returncode == 0 else None},
              opts.resume)
    rows = []
    runner = Path(__file__).with_name("run.py")
    for repeat, broker, streams in planned:
        path = opts.out / f"{broker}-{streams}-r{repeat}.json"
        if not path.exists():
            cmd = [sys.executable, str(runner), broker, "--streams", str(streams),
                   "--seed", str(opts.seed), "--out", str(path), *extra]
            print(f"Starting {path.stem}", flush=True)
            result = subprocess.run(cmd)
            if not path.exists():
                row = {"broker": broker, "streams": streams, "error": f"runner exited {result.returncode}"}
                path.write_text(json.dumps(row, indent=2) + "\n")
        rows.append(json.loads(path.read_text()))
        report = summarize(rows)
        (opts.out / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
        (opts.out / "summary.md").write_text(markdown(report))
    return int(any(r["failed"] for r in summarize(rows)))


if __name__ == "__main__":
    raise SystemExit(main())
