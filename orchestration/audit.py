#!/usr/bin/env python3
"""Audit a matrix against its plan before publishing the measurements."""
import argparse
import json
import math
from pathlib import Path

from run import BUDGET, EPISODE, TIMED, cpu_set, verify_budget


def durability_evidence(row, broker):
    evidence = row.get("evidence", {})
    readiness = row.get("readiness", {})
    topic_config = evidence.get("topic_config", {})
    if broker == "nats":
        nodes = readiness.get("jetstream", [])
        if len(nodes) != 3 or any(c.get("sync_always") is not True for c in nodes):
            return ["missing live JetStream sync_always on all three nodes"]
    elif broker == "robustmq":
        leaders = evidence.get("partition_leaders", {})
        if (len(leaders) != 12 or leaders != evidence.get("partition_leaders_after")
                or any(p["epoch"] < 0 for p in leaders.values())):
            return ["missing or unstable live RobustMQ partition leaders and epochs"]
        inodes = readiness.get("ext4_sync_inode_files_per_node", [])
        if len(inodes) != 3 or min(inodes) <= 0 or topic_config.get("min.insync.replicas") != "2":
            return ["missing RobustMQ stable-storage and minimum ISR evidence"]
    elif broker == "redpanda":
        if (topic_config.get("write.caching") != "false" or
                not all("--unsafe-bypass-fsync=false" in n["argv"] for n in row.get("containers", []))):
            return ["missing live Redpanda write caching and fsync settings"]
    elif broker == "kafka":
        if topic_config.get("flush.messages") != "1" or topic_config.get("min.insync.replicas") != "2":
            return ["missing live Kafka flush threshold or minimum ISR"]
    elif broker in ("redis", "valkey"):
        if (readiness.get("online_replicas") != 2 or evidence.get("appendfsync") != "always"
                or evidence.get("replica_fsync") != 1 or evidence.get("local_fsync") != 1):
            return ["missing Redis-compatible two-copy AOF barrier"]
    elif broker == "iggy":
        if evidence.get("durability") != "persisted" or len(evidence.get("members", [])) != 3:
            return ["missing live Iggy persisted mode or roster"]
    elif broker == "pulsar":
        keys = ("bookkeeper_ensemble", "bookkeeper_write_quorum", "bookkeeper_ack_quorum")
        if [evidence.get(k) for k in keys] != [3, 3, 2] or len(readiness.get("brokers", [])) != 3:
            return ["missing live Pulsar durable ensemble"]
    elif broker == "rabbitmq":
        queues = readiness.get("quorum_queues", [])
        if len(queues) != (24 if row.get("followers") else 12) or any(
            len(q.get("members", [])) != 3 for q in queues
        ):
            return ["missing RabbitMQ quorum membership"]
    elif broker == "artemis" and evidence.get("mirrors_read_back") != 2:
        return ["missing independent readback on both Artemis mirrors"]
    return []


def follower_evidence(row):
    n = row.get("followers", 0)
    if not n:
        return ["unexpected live delivery evidence"] if "live" in row else []
    result = row.get("result", {})
    live = row.get("live", {})
    copies = live.get("copies", [])
    if n != 2 or len(copies) != n:
        return ["expected two distinct live subscribers"]
    for i, copy in enumerate(copies):
        if any(copy.get(k) != result.get(k) or k not in result for k in ("events", "primed", "payload_bytes")):
            return [f"incomplete live payload coverage for subscriber {i}"]
        p = copy.get("send_to_delivery_ms", {})
        values = [p.get(k, -1) for k in ("p50", "p99", "max")]
        if values != sorted(values) or any(not math.isfinite(v) or v < 0 for v in values):
            return [f"invalid live latency samples for subscriber {i}"]
    drain = live.get("drain_seconds", -1)
    return [] if math.isfinite(drain) and drain >= 0 else ["invalid subscriber drain duration"]


def episode_problems(row, broker, streams):
    problems = []
    rounds = row.get("rounds", 0)
    result = row.get("result", {})
    if result.get("events") != streams * rounds or result.get("primed") != 2 * streams or not rounds:
        problems.append("event counts do not cover every stream and round")
    if result.get("workload") != EPISODE:
        problems.append("unexpected workload")
    readbacks = {"precog": 16 * (rounds + 2), "precog6": 16 * (rounds + 2), "s2lite": 16 * (rounds + 2), "postgres": 16 * (rounds + 2), "nats": 32, "redis": 32, "valkey": 32, "artemis": 36}
    if broker == "robustmq" and row.get("evidence", {}).get("readback_mode") == "complete_payload_scan":
        readbacks[broker] = streams * (rounds + 2)
    if row.get("followers"):
        readbacks.update(rabbitmq=None, artemis=24)
    if row.get("verified_payloads") != readbacks.get(broker, 12):
        problems.append("readback count does not cover every sample")
    return problems


def timed_problems(row, broker, profile):
    """A timed cell is bounded by wall time, not by a record count."""
    problems = []
    result = row.get("result", {})
    if result.get("workload") != profile or row.get("profile") != profile:
        problems.append("unexpected workload")
    if result.get("record_schema") != EPISODE or result.get("sessions") != row.get("sessions"):
        problems.append("record schema or session count differs from the case")
    if result.get("duration_seconds") != row.get("duration_seconds") or result.get("seconds") != row.get(
            "duration_seconds") or result.get("warmup_seconds") != row.get("warmup_seconds"):
        problems.append("measurement window differs from the case")
    events, total = result.get("events", 0), result.get("total_events", 0)
    if not 0 < events <= total or result.get("stored_streams", 0) < 1 or result.get("appends", 0) < 1:
        problems.append("no acknowledged records in the window")
    if result.get("client_limited") or result.get("scheduling_lag_ms", {}).get("p99", math.inf) > row.get(
            "max_lag_ms", 0):
        problems.append("driver scheduling lag exceeded its limit")
    for key in ("scheduled_to_ack_ms", "append_to_ack_ms", "scheduling_lag_ms"):
        p = result.get(key, {})
        values = [p.get(k, -1) for k in ("p50", "p99", "p999", "max")]
        if values != sorted(values) or any(not math.isfinite(v) or v < 0 for v in values):
            problems.append(f"invalid {key} quantiles")
    if result.get("scheduled_to_ack_ms", {}).get("p99", 0) < result.get("append_to_ack_ms", {}).get("p50", 0):
        problems.append("scheduled-to-ack latency below the append latency")
    if result.get("meets_target") != (result.get("scheduled_to_ack_ms", {}).get("p99", math.inf)
                                      <= result.get("p99_target_ms", -1)):
        problems.append("target verdict disagrees with the p99")
    readbacks = {"precog": row.get("readback_sample_events"), "precog6": row.get("readback_sample_events"), "s2lite": row.get("readback_sample_events"), "postgres": row.get("readback_sample_events"), "nats": 2 * row.get("readback_streams", 0),
                 "redis": 2 * row.get("readback_streams", 0), "valkey": 2 * row.get("readback_streams", 0),
                 "artemis": 36}
    if broker == "robustmq" and row.get("evidence", {}).get("readback_mode") == "complete_payload_scan":
        readbacks[broker] = total
    if row.get("readback_streams") != min(16, result.get("stored_streams", 0)) or \
            row.get("verified_payloads") != readbacks.get(broker, 12):
        problems.append("readback count does not cover every sample")
    return problems


def audit_row(row, broker, streams, seed, profile=EPISODE):
    if "error" in row:
        return [row["error"]]
    if "cleanup_errors" in row:
        return list(row["cleanup_errors"])
    if "smoke" in row:
        return ["smoke run: unpinned, shared client CPUs and a reduced memory budget; never publishable"]
    problems = []
    timed = profile in TIMED
    if (row.get("broker"), row.get("sessions" if timed else "streams"), row.get("seed")) != (broker, streams, seed):
        problems.append("case identity differs from the plan")
    result = row.get("result", {})
    problems += timed_problems(row, broker, profile) if timed else episode_problems(row, broker, streams)
    nodes = row.get("containers", [])
    if len(nodes) != 3:
        problems.append("expected three broker cgroups")
    seen = cpu_set(row["client_cpus"])
    for i, node in enumerate(nodes):
        try:
            limits = node["limits"]
            cpus = cpu_set(limits["cpuset.cpus.effective"])
            verify_budget(limits, min(cpus))
            if seen & cpus:
                problems.append(f"broker cgroup {i} overlaps another broker or the client")
            seen.update(cpus)
        except (KeyError, RuntimeError, ValueError) as exc:
            problems.append(f"broker cgroup {i} has invalid limits: {exc}")
    resources = row.get("resources", [])
    if len(resources) != 3 or any(n["oom_kills"] or n["peak_mib"] > BUDGET / (1 << 20) for n in resources):
        problems.append("missing resources, OOM, or peak memory above the node budget")
    seconds = result.get("seconds", 0)
    rate = result.get("events_per_second", 0)
    if seconds <= 0 or not math.isclose(rate, result["events"] / seconds, rel_tol=1e-9):
        problems.append("inconsistent elapsed time or throughput")
    for key in ("driver_sha256", "runner_sha256"):
        if len(row.get(key, "")) != 64:
            problems.append(f"missing {key}")
    return problems + durability_evidence(row, broker) + follower_evidence(row)


def audit(directory):
    plan = json.loads((directory / "plan.json").read_text())
    findings = {}
    signatures = {}
    versions = set()
    pending = []
    args = plan.get("runner_args", [])
    followers = int(args[args.index("--followers") + 1]) if "--followers" in args else 0
    profile = plan.get("profile", EPISODE)
    for repeat, broker, streams in plan["cases"]:
        case = f"{broker}-{streams}-r{repeat}"
        path = directory / f"{case}.json"
        if not path.exists():
            pending.append(case)
            continue
        try:
            row = json.loads(path.read_text())
            problems = audit_row(row, broker, streams, plan["seed"], profile)
            if not problems:
                if row.get("followers", 0) != followers:
                    problems.append("subscriber count differs from the plan")
                result = row["result"]
                if profile in TIMED:
                    # The schedule is deterministic: repeats send the same records.
                    chosen = (row["workers"], row["warmup_seconds"], row["duration_seconds"], row["gap_cap_seconds"],
                              result["total_events"], result["events"], result["payload_bytes"])
                else:
                    chosen = (row["rounds"], row["workers"], result["payload_bytes"], result["event_kinds"])
                if chosen != signatures.setdefault(streams, chosen):
                    problems.append("payload or workload arguments differ from other runs at this cardinality")
                versions.add((row["driver_sha256"], row["runner_sha256"]))
        except (ValueError, KeyError, TypeError) as exc:
            problems = [f"malformed evidence: {exc}"]
        if problems:
            findings[case] = problems
    if len(versions) > 1:
        findings["campaign"] = ["valid rows use different driver or runner builds"]
    valid = len(plan["cases"]) - len(pending) - sum(key != "campaign" for key in findings)
    return {"planned": len(plan["cases"]), "valid_rows": valid, "pending": pending, "findings": findings}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--partial", action="store_true")
    args = parser.parse_args()
    report = audit(args.directory)
    print(json.dumps(report, indent=2))
    raise SystemExit(int(bool(report["findings"] or (report["pending"] and not args.partial))))
