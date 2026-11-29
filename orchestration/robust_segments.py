#!/usr/bin/env python3
"""Inspect one replica's RobustMQ v0.4.11 benchmark segments after the runner exits."""
import argparse
from collections import defaultdict
from contextlib import ExitStack
import json
from pathlib import Path
import re
import struct
import time


def audit_segments(streams):
    seen = set()
    examples, partitions = [], []
    for partition, stream in enumerate(streams):
        count, gaps, position = 0, 0, 0
        while header := stream.read(16):
            offset, total, metadata = struct.unpack(">QII", header)
            if offset < position:
                raise ValueError(f"partition {partition} has decreasing offsets at {offset}")
            gaps += offset - position
            position = offset + 1
            stream.seek(metadata, 1)
            protocol, = struct.unpack(">I", stream.read(4))
            stream.seek(protocol, 1)
            size, = struct.unpack(">I", stream.read(4))
            if total != metadata + protocol + size or not 0 < size <= 1 << 20:
                raise ValueError(f"partition {partition} has an invalid record size at {offset}")
            data = stream.read(size)
            if len(data) != size:
                raise ValueError(f"partition {partition} has a truncated record at {offset}")
            payload = json.loads(data)
            if payload["schema"] != "agent-episode-v1":
                raise ValueError("unexpected payload schema")
            key = (payload["stream"], payload["seq"])
            if key in seen and len(examples) < 8:
                examples.append({"stream": key[0], "sequence": key[1], "partition": partition, "offset": offset})
            seen.add(key)
            count += 1
        partitions.append({"records": count, "gaps": gaps})
    physical = sum(p["records"] for p in partitions)
    return {"physical_records": physical, "unique_agent_events": len(seen),
            "duplicate_records": physical - len(seen), "unused_offsets": sum(p["gaps"] for p in partitions),
            "duplicate_examples": examples, "partitions": partitions}


def open_segments(root, finished, stack):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and not finished.exists():
        topics = defaultdict(dict)
        for path in root.glob("*/0.msg"):
            match = re.fullmatch(r"([a-z0-9]+)-([0-9]+)", path.parent.name)
            if match:
                topics[match[1]][int(match[2])] = path
        candidates = [topic for topic in topics.values() if set(topic) == set(range(12))]
        if len(candidates) == 1:
            topic = candidates[0]
            return [stack.enter_context(topic[i].open("rb")) for i in range(12)]
        time.sleep(1)
    raise RuntimeError("could not open the twelve benchmark segments before cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("engine_directory", type=Path)
    parser.add_argument("--wait-for", type=Path, required=True)
    args = parser.parse_args()
    with ExitStack() as stack:
        segments = open_segments(args.engine_directory, args.wait_for, stack)
        deadline = time.monotonic() + 5400
        while not args.wait_for.is_file():
            if time.monotonic() >= deadline:
                raise RuntimeError("measurement did not finish")
            time.sleep(1)
        print(json.dumps(audit_segments(segments), indent=2))
