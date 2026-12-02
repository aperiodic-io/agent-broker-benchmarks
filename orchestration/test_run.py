import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from run import BUDGET, GIB, disk_guard, driver_args, node_count, s3_bucket_request, verify_budget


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
                               max_lag_ms=5, precog_compression="on")
        args = driver_args(opts, ["a:1", "b:1", "c:1"])
        self.assertIn("-sessions", args)
        self.assertEqual(args[args.index("-duration") + 1], "300s")
        self.assertEqual(args[args.index("-p99-target") + 1], "50ms")
        self.assertNotIn("-rounds", args)

    def test_precog_compression_is_explicit_and_only_for_precog(self):
        base = dict(driver=Path("bin/agent-bench"), namespace="bench", workers=128, seed=7, timeout=600,
                    profile="agent-episode-v1", streams=100, rounds=14, followers=0)
        on = driver_args(SimpleNamespace(**base, broker="precog", precog_compression="on"), ["a:1"] * 3)
        off = driver_args(SimpleNamespace(**base, broker="precog", precog_compression="off"), ["a:1"] * 3)
        other = driver_args(SimpleNamespace(**base, broker="s2lite", precog_compression="off"), ["a:1"] * 3)
        self.assertIn("-precog-compression=true", on)
        self.assertIn("-precog-compression=false", off)
        self.assertFalse(any(a.startswith("-precog-compression") for a in other))

    def test_six_node_precog_drives_the_precog_adapter_with_six_endpoints(self):
        base = dict(driver=Path("bin/agent-bench"), namespace="bench", workers=128, seed=7, timeout=600,
                    profile="agent-episode-v1", streams=100, rounds=14, followers=0, precog_compression="on")
        args = driver_args(SimpleNamespace(**base, broker="precog6"), [f"a:{i}" for i in range(6)])
        self.assertEqual(args[args.index("-broker") + 1], "precog")
        self.assertEqual(len(args[args.index("-endpoints") + 1].split(",")), 6)
        self.assertEqual((node_count("precog6"), node_count("precog"), node_count("redpanda")), (6, 3, 3))

    def test_one_cpu_budget(self):
        values = {"cpu.max": "100000 100000", "cpuset.cpus.effective": "4",
                  "memory.max": str(BUDGET), "memory.swap.max": "0"}
        verify_budget(values, 4, 1)
        with self.assertRaises(RuntimeError):
            verify_budget(values, 4, 2)


class S3(unittest.TestCase):
    def test_bucket_request_is_signed_for_the_host_and_path(self):
        request = s3_bucket_request("http://10.0.0.1:9000", "s2lite", "user", "secret")
        self.assertEqual((request.get_method(), request.full_url), ("PUT", "http://10.0.0.1:9000/s2lite"))
        auth = request.get_header("Authorization")
        self.assertRegex(auth, r"^AWS4-HMAC-SHA256 Credential=user/\d{8}/us-east-1/s3/aws4_request, "
                               r"SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=[0-9a-f]{64}$")
        self.assertNotIn("secret", auth)
