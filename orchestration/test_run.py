import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from run import GIB, disk_guard, driver_args, verify_budget


class Budget(unittest.TestCase):
    def test_disk_guard_checks_data_and_docker(self):
        data, docker = Path("/data"), Path("/docker")
        with patch("run.shutil.disk_usage", side_effect=[
            SimpleNamespace(free=12 * GIB), SimpleNamespace(free=7 * GIB)
        ]):
            with self.assertRaisesRegex(RuntimeError, "/docker"):
                disk_guard(data, 8, docker)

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


class Driver(unittest.TestCase):
    def test_timed_profiles_pass_their_schedule_instead_of_rounds(self):
        opts = SimpleNamespace(driver=Path("bin/agent-bench"), broker="precog", namespace="bench", workers=1024,
                               seed=7, timeout=600, profile="agent-paced-v1", sessions=50000, warmup=60,
                               duration=300, gap_cap=900, burst_window_ms=10, linger_ms=0, p99_target_ms=50,
                               max_lag_ms=5)
        args = driver_args(opts, ["a:1", "b:1", "c:1"])
        self.assertIn("-sessions", args)
        self.assertEqual(args[args.index("-duration") + 1], "300s")
        self.assertEqual(args[args.index("-p99-target") + 1], "50ms")
        self.assertNotIn("-rounds", args)
