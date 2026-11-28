#!/usr/bin/env python3
"""Audit a matrix against its plan before publishing the measurements."""
import argparse
import json
import math
from pathlib import Path

from run import BUDGET, cpu_set, verify_budget


def audit_row(row, broker, streams, seed):
    if "error" in row:
        return [row["error"]]
    if "cleanup_errors" in row:
        return list(row["cleanup_errors"])
    problems = []
    if (row.get("broker"), row.get("streams"), row.get("seed")) != (broker, streams, seed):
        problems.append("case identity differs from the plan")
    rounds = row.get("rounds", 0)
    result = row.get("result", {})
    if result.get("events") != streams * rounds or result.get("primed") != 2 * streams or not rounds:
        problems.append("event counts do not cover every stream and round")
    if result.get("workload") != "agent-episode-v1":
        problems.append("unexpected workload")
    readbacks = {"precog": 16 * (rounds + 2), "nats": 32, "redis": 32, "valkey": 32, "artemis": 36}
    if row.get("verified_payloads") != readbacks.get(broker, 12):
        problems.append("readback count does not cover every sample")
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
    return problems


def audit(directory):
    plan = json.loads((directory / "plan.json").read_text())
    findings = {}
    signatures = {}
    versions = set()
    pending = []
    for repeat, broker, streams in plan["cases"]:
        case = f"{broker}-{streams}-r{repeat}"
        path = directory / f"{case}.json"
        if not path.exists():
            pending.append(case)
            continue
        try:
            row = json.loads(path.read_text())
            problems = audit_row(row, broker, streams, plan["seed"])
            if not problems:
                result = row["result"]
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
