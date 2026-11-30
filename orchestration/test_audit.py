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


def timed(**changes):
    latency = {"p50": 2, "p99": 9, "p999": 20, "max": 30}
    lag = {"p50": .1, "p99": 1, "p999": 2, "max": 4}
    result = {"workload": "agent-paced-v1", "record_schema": "agent-episode-v1", "sessions": 1000,
              "seconds": 300, "duration_seconds": 300, "warmup_seconds": 60, "events": 35000,
              "total_events": 43000, "stored_streams": 1010, "appends": 35000, "events_per_second": 35000 / 300,
              "scheduled_to_ack_ms": latency, "append_to_ack_ms": dict(latency), "scheduling_lag_ms": lag,
              "p99_target_ms": 50, "meets_target": True, "client_limited": False}
    result.update(changes)
    return {"broker": "precog", "profile": "agent-paced-v1", "sessions": 1000, "seed": 22, "workers": 1024,
            "client_cpus": "8-11",
            "duration_seconds": 300, "warmup_seconds": 60, "max_lag_ms": 5, "readback_streams": 16,
            "readback_sample_events": 700, "verified_payloads": 700, "result": result}


class TimedAudit(unittest.TestCase):
    def problems(self, row):
        return [p for p in audit_row(row, "precog", 1000, 22, "agent-paced-v1")
                if "cgroup" not in p and "resources" not in p and "sha256" not in p]

    def test_wall_time_bounded_cells_need_no_fixed_record_count(self):
        self.assertEqual(self.problems(timed()), [])

    def test_client_limited_or_inconsistent_rows_are_rejected(self):
        self.assertIn("driver scheduling lag exceeded its limit",
                      self.problems(timed(scheduling_lag_ms={"p50": 1, "p99": 6, "p999": 7, "max": 8})))
        self.assertIn("target verdict disagrees with the p99", self.problems(timed(meets_target=False)))
        self.assertIn("measurement window differs from the case", self.problems(timed(seconds=200)))
        row = timed()
        row["verified_payloads"] = 699
        self.assertIn("readback count does not cover every sample", self.problems(row))


class Smoke(unittest.TestCase):
    def test_smoke_rows_are_never_publishable(self):
        row = timed()
        row["smoke"] = {"cgroup": "v1"}
        self.assertIn("smoke", " ".join(audit_row(row, "precog", 1000, 22, "agent-paced-v1")))
