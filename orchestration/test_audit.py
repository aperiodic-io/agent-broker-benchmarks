import unittest

from audit import audit_row, durability_evidence, follower_evidence
from run import BUDGET


class Audit(unittest.TestCase):
    def test_two_complete_stream_readers_are_required(self):
        copy = {"events": 1400, "primed": 200, "payload_bytes": 5000,
                "send_to_delivery_ms": {"p50": 1, "p99": 2, "max": 3}}
        row = {"followers": 2, "result": {"events": 1400, "primed": 200, "payload_bytes": 5000},
               "live": {"copies": [copy, dict(copy)], "drain_seconds": .1}}
        self.assertEqual(follower_evidence(row), [])
        row["live"]["copies"][1]["events"] -= 1
        self.assertTrue(follower_evidence(row))
        row["live"]["copies"].pop()
        self.assertTrue(follower_evidence(row))

    def test_disk_aborted_rows_keep_their_error(self):
        self.assertEqual(audit_row({"error": "disk reserve"}, "nats", 100, 22), ["disk reserve"])

    def test_live_sync_and_leader_checks_are_required_for_publication(self):
        self.assertIn("sync", " ".join(durability_evidence({"readiness": {"jetstream": [{}] * 3}}, "nats")))
        incomplete = {"evidence": {"partition_leaders": {}, "partition_leaders_after": {}}}
        self.assertIn("leaders", " ".join(durability_evidence(incomplete, "robustmq")))

    def test_rejects_wrong_resource_limits_and_missing_readback(self):
        row = {"broker": "nats", "streams": 100, "seed": 22, "workers": 128, "rounds": 14,
               "client_cpus": "8-11", "verified_payloads": 0, "resources": [],
               "result": {"events": 1400, "primed": 200, "workload": "agent-episode-v1"},
               "containers": [{"limits": {"cpu.max": "200000 100000", "memory.max": str(BUDGET // 2),
                                           "memory.swap.max": "0", "cpuset.cpus.effective": cpus}}
                              for cpus in ("2-3", "4-5", "6-7")]}
        problems = " ".join(audit_row(row, "nats", 100, 22))
        self.assertIn("memory.max", problems)
        self.assertIn("readback", problems)
