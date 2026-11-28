import unittest

from audit import audit_row
from run import BUDGET


class Audit(unittest.TestCase):
    def test_disk_aborted_rows_keep_their_error(self):
        self.assertEqual(audit_row({"error": "disk reserve"}, "nats", 100, 22), ["disk reserve"])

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
