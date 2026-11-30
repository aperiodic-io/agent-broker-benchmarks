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

from run import EPISODE, IMAGES, PROFILES, TIMED

STREAMS = (100, 1000, 10000, 50000)
SESSIONS = (1000, 10000, 25000, 50000, 100000, 200000)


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


def valid(row):
    return "result" in row and "error" not in row and "cleanup_errors" not in row


def summarize(rows):
    if any(row.get("profile", EPISODE) in TIMED for row in rows):
        return summarize_timed(rows)
    cells = {}
    for row in rows:
        cells.setdefault((row["broker"], row["streams"]), []).append(row)
    report = []
    for (broker, streams), attempts in sorted(cells.items()):
        good = [r for r in attempts if valid(r)]
        cell = {"broker": broker, "streams": streams, "successful": len(good),
                "failed": len(attempts) - len(good)}
        if good:
            for metric in ("events_per_second", "payload_mib_per_second"):
                cell[metric] = spread([r["result"][metric] for r in good])
            # The offered rate per stream: ~190/s at 100 streams is 600–900x a busy real session.
            cell["events_per_second_per_stream"] = spread([r["result"]["events_per_second"] / streams
                                                           for r in good])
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


def cluster(row):
    resources = row["resources"]
    return {"cluster_cpu_cores": sum(n["cpu_cores_average"] for n in resources),
            "max_node_steady_anon_mib": max(n["steady"]["anon_mib"] for n in resources),
            "max_node_steady_charged_mib": max(n["steady"]["charged_mib"] for n in resources),
            "max_node_peak_mib": max(n["peak_mib"] for n in resources)}


def summarize_timed(rows):
    cells = {}
    for row in rows:
        cells.setdefault((row["broker"], row["sessions"]), []).append(row)
    report = []
    for (broker, sessions), attempts in sorted(cells.items()):
        good = [r for r in attempts if valid(r)]
        limited = [r for r in attempts if r.get("result", {}).get("client_limited")]
        cell = {"broker": broker, "sessions": sessions, "profile": attempts[0].get("profile"),
                **({"smoke": True} if any("smoke" in r for r in attempts) else {}),
                "successful": len(good), "failed": len(attempts) - len(good), "client_limited": len(limited)}
        if good:
            results = [r["result"] for r in good]
            for metric in ("events_per_second", "events_per_second_per_session", "appends_per_second",
                           "records_per_append", "payload_mib_per_second", "stored_streams",
                           "client_cpu_cores", "driver_heap_bytes_per_session"):
                cell[metric] = spread([r[metric] for r in results])
            for latency in ("scheduled_to_ack_ms", "append_to_ack_ms", "scheduling_lag_ms"):
                cell[latency] = {p: spread([r[latency][p] for r in results]) for p in ("p50", "p99", "p999", "max")}
            for key in cluster(good[0]):
                cell[key] = spread([cluster(r)[key] for r in good])
            cell["cluster_cpu_us_per_event"] = spread([
                cluster(r)["cluster_cpu_cores"] * 1e6 / r["result"]["events_per_second"] for r in good])
            cell["p99_target_ms"] = results[0]["p99_target_ms"]
            cell["meets_target"] = all(r["meets_target"] for r in results)
            batch = {r.get("batch_api") for r in results}
            if batch != {None}:
                cell["batch_api"] = "/".join(sorted(b or "none" for b in batch))
        report.append(cell)
    return report


def capacity(cells):
    """The largest swept session count at which every smaller cell also had only
    valid attempts and a median p99 scheduled-to-ack latency within the target."""
    out = {}
    for cell in sorted((c for c in cells if "sessions" in c), key=lambda c: (c["broker"], c["sessions"])):
        entry = out.setdefault(cell["broker"], {"broker": cell["broker"], "sessions": None, "limit": None,
                                                "swept_max": None})
        entry["swept_max"] = cell["sessions"]
        if entry["limit"]:
            continue
        if cell["client_limited"]:
            entry["limit"] = f"client-limited at {cell['sessions']:,}"
        elif cell["failed"] or not cell["successful"]:
            entry["limit"] = f"failed or invalid attempts at {cell['sessions']:,}"
        elif cell["scheduled_to_ack_ms"]["p99"]["median"] > cell["p99_target_ms"]:
            entry["limit"] = f"p99 above {cell['p99_target_ms']} ms at {cell['sessions']:,}"
        else:
            entry["sessions"] = cell["sessions"]
            entry["events_per_second"] = cell["events_per_second"]["median"]
            entry["cluster_cpu_us_per_event"] = cell["cluster_cpu_us_per_event"]["median"]
    for entry in out.values():
        entry["limit"] = entry["limit"] or "not reached in the sweep"
    return list(out.values())


def markdown_timed(cells):
    profile = next((c["profile"] for c in cells if c.get("profile")), "timed")
    target = next((c["p99_target_ms"] for c in cells if "p99_target_ms" in c), 50)
    lines = [f"# Session capacity: {profile}", ""]
    if any(c.get("smoke") for c in cells):
        lines += ["**Smoke run.** Brokers were unpinned, shared the client's CPUs and had a reduced memory "
                  "budget on a cgroup v1 host. These cells only show that each broker runs the profile; they "
                  "are not comparable with the published matrix and the audit rejects them.", ""]
    lines += [
             f"Capacity is the largest swept number of concurrent sessions served with a median p99 "
             f"scheduled-to-ack latency of at most {target} ms, zero failed appends and no client-limited "
             "attempt at that or any smaller session count. Latency counts from each record's scheduled "
             "time, so queueing behind a slow append counts against the broker.", "",
             "| Broker | Sessions served | Limit | Events/s at capacity | Cluster CPU µs/event |",
             "| --- | ---: | --- | ---: | ---: |"]
    for entry in capacity(cells):
        served = f"{entry['sessions']:,}" if entry["sessions"] else "below the sweep"
        if entry["sessions"] and entry["limit"] == "not reached in the sweep":
            served = f"≥ {served}"
        rate = f"{entry['events_per_second']:,.0f}" if entry["sessions"] else "—"
        cpu = f"{entry['cluster_cpu_us_per_event']:.0f}" if entry["sessions"] else "—"
        lines.append(f"| {entry['broker']} | {served} | {entry['limit']} | {rate} | {cpu} |")
    header = ("Broker", "Sessions", "Valid / attempted", "Events/s", "Events/s per session", "Records/append",
              "p50 ms", "p99 ms", "Append p99 ms", "Lag p99 ms", "CPU cores cluster", "Cluster µs/event",
              "Client cores", "Max node charged MiB")
    lines += ["", "Values are medians of valid runs. p50 and p99 count from the scheduled time; append p99 "
              "counts from the call; lag is the driver's own delay before the call.", "",
              "| " + " | ".join(header) + " |", "| " + " | ".join(["---", *(["---:"] * (len(header) - 1))]) + " |"]
    for row in cells:
        good, failed = row["successful"], row["failed"]
        values = [row["broker"], f"{row['sessions']:,}", f"{good} / {good + failed}"]
        if good:
            values += [f"{row['events_per_second']['median']:,.0f}",
                       f"{row['events_per_second_per_session']['median']:.3f}",
                       f"{row['records_per_append']['median']:.2f}",
                       f"{row['scheduled_to_ack_ms']['p50']['median']:.2f}",
                       f"{row['scheduled_to_ack_ms']['p99']['median']:.2f}",
                       f"{row['append_to_ack_ms']['p99']['median']:.2f}",
                       f"{row['scheduling_lag_ms']['p99']['median']:.2f}",
                       f"{row['cluster_cpu_cores']['median']:.2f}",
                       f"{row['cluster_cpu_us_per_event']['median']:.0f}",
                       f"{row['client_cpu_cores']['median']:.2f}",
                       f"{row['max_node_steady_charged_mib']['median']:.0f}"]
        else:
            values += ["—"] * (len(header) - 3)
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def markdown(cells):
    if any("sessions" in c for c in cells):
        return markdown_timed(cells)
    header = ("Broker", "Streams", "Valid / attempted", "Events/s median [range]", "Events/s per stream",
              "MiB/s", "p99 ms",
              "CPU cores cluster", "Max node anon MiB", "Max node charged MiB", "Max node peak MiB")
    live = any("live" in row for row in cells)
    if live:
        header += ("Live deliveries/s", "Worst subscriber p99 ms", "Drain s")
    lines = ["# Durable ingestion results", "",
             "Values are medians of valid runs. Node memory columns use the highest node in each run.",
             "",
             "This saturated closed loop measures how fast a broker drains a backlog. Events/s per stream "
             "is the rate each stream received. A busy real coding-agent session writes 0.2–0.3 events/s, "
             "so at 100 streams, where each stream receives tens to hundreds of events/s, the cell is a "
             "history-depth and saturation test, not 100 agents. agent-paced-v1 measures session capacity.",
             "", "| " + " | ".join(header) + " |",
             "| " + " | ".join(["---", *(["---:"] * (len(header) - 1))]) + " |"]
    for row in cells:
        good, failed = row["successful"], row["failed"]
        values = [row["broker"], f"{row['streams']:,}", f"{good} / {good + failed}"]
        if good:
            rate = row["events_per_second"]
            values.append(f"{rate['median']:,.0f} [{rate['min']:,.0f}–{rate['max']:,.0f}]")
            values.append(f"{rate['median'] / row['streams']:,.2f}")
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
    parser.add_argument("--profile", choices=PROFILES, default=EPISODE)
    parser.add_argument("--streams", type=int, nargs="+", choices=STREAMS)
    parser.add_argument("--sessions", type=int, nargs="+",
                        help=f"timed profiles: active sessions to sweep (default {' '.join(map(str, SESSIONS))})")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("runner_args", nargs=argparse.REMAINDER,
                        help="run.py arguments following --")
    opts = parser.parse_args()
    timed = opts.profile in TIMED
    if timed and opts.streams or not timed and opts.sessions:
        parser.error("agent-episode-v1 sweeps --streams; timed profiles sweep --sessions")
    sizes = (opts.sessions or SESSIONS) if timed else (opts.streams or STREAMS)
    if (opts.repetitions < 1 or len(set(opts.brokers)) != len(opts.brokers) or len(set(sizes)) != len(sizes)
            or min(sizes) < 1):
        parser.error("use positive repetitions, distinct brokers and distinct cardinalities")
    extra = opts.runner_args
    if extra and extra[0] == "--":
        extra = extra[1:]
    planned = cases(opts.brokers, opts.repetitions, opts.seed, sizes)
    source = subprocess.run(["git", "-C", str(Path(__file__).resolve().parents[1]), "rev-parse", "HEAD"],
                            text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    plan = {"cases": [list(c) for c in planned], "seed": opts.seed, "runner_args": extra,
            "source_revision": source.stdout.strip() if source.returncode == 0 else None}
    if timed:
        plan["profile"] = opts.profile
    save_plan(opts.out, plan, opts.resume)
    rows = []
    runner = Path(__file__).with_name("run.py")
    for repeat, broker, size in planned:
        path = opts.out / f"{broker}-{size}-r{repeat}.json"
        if not path.exists():
            scale = ["--profile", opts.profile, "--sessions", str(size)] if timed else ["--streams", str(size)]
            cmd = [sys.executable, str(runner), broker, *scale,
                   "--seed", str(opts.seed), "--out", str(path), *extra]
            print(f"Starting {path.stem}", flush=True)
            result = subprocess.run(cmd)
            if not path.exists():
                row = {"broker": broker, ("sessions" if timed else "streams"): size,
                       "error": f"runner exited {result.returncode}"}
                if timed:
                    row["profile"] = opts.profile
                path.write_text(json.dumps(row, indent=2) + "\n")
        rows.append(json.loads(path.read_text()))
        report = summarize(rows)
        (opts.out / "summary.json").write_text(json.dumps(report, indent=2) + "\n")
        (opts.out / "summary.md").write_text(markdown(report))
    return int(any(r["failed"] for r in summarize(rows)))


if __name__ == "__main__":
    raise SystemExit(main())
