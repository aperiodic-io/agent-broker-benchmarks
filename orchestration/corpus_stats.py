#!/usr/bin/env python3
"""Summarize agent-bench -corpus output without writing the corpus to disk."""
import collections
import hashlib
import json
import math
import sys


def describe(lines):
    sizes = collections.defaultdict(list)
    digest = hashlib.sha256()
    for line in lines:
        digest.update(line)
        sizes[json.loads(line)["kind"]].append(len(line.rstrip(b"\n")))
    out = {}
    for kind, values in sorted(sizes.items()):
        values.sort()
        out[kind] = {"records": len(values), "payload_bytes": sum(values),
                     "p50": values[math.ceil(.50 * len(values)) - 1],
                     "p95": values[math.ceil(.95 * len(values)) - 1],
                     "p99": values[math.ceil(.99 * len(values)) - 1], "max": values[-1]}
    return {"sha256_jsonl": digest.hexdigest(), "by_kind": out}


if __name__ == "__main__":
    print(json.dumps(describe(sys.stdin.buffer), indent=2))
