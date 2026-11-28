import unittest

from run import GIB, verify_budget


class Budget(unittest.TestCase):
    def test_exact_budget_and_no_swap(self):
        verify_budget({"cpu.max": "200000 100000", "cpuset.cpus.effective": "2-3",
                       "memory.max": str(8 * GIB), "memory.swap.max": "0"}, 2)

    def test_refuses_incorrect_affinity_and_unlimited_quota(self):
        values = {"cpu.max": "200000 100000", "cpuset.cpus.effective": "2-3",
                  "memory.max": str(8 * GIB), "memory.swap.max": "0"}
        for key, value in [("cpu.max", "max 100000"), ("cpuset.cpus.effective", "2"),
                           ("memory.max", str(4 * GIB)), ("memory.swap.max", "max")]:
            with self.assertRaisesRegex(RuntimeError, key):
                verify_budget({**values, key: value}, 2)
