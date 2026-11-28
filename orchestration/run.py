#!/usr/bin/env python3
"""Run one isolated three-node benchmark and retain its evidence as JSON."""
import argparse
import hashlib
import json
import os
import platform
import re
import selectors
import shutil
import signal
import socket
import statistics
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from contextlib import contextmanager
import fcntl

ROOT = Path(__file__).resolve().parents[1]
GIB = 1 << 30
MIB = 1 << 20
BUDGET = 8 * GIB
IMAGES = {
    "nats": "docker.io/library/nats@sha256:71092f77d707a4a81b12aca5096d6b2d2e07ad16aa57c84066940a17af74f61a",
    "redis": "docker.io/library/redis@sha256:987c376c727652f99625c7d205a1cba3cb2c53b92b0b62aade2bd48ee1593232",
    "redpanda": "redpandadata/redpanda@sha256:9a47c1f8d6736f98fa2616f6f0b715c051cb0bdac1a1176e38321bf45a5b572d",
    "kafka": "apache/kafka@sha256:bff074a5d0051dbc0bbbcd25b045bb1fe84833ec0d3c7c965d1797dd289ec88f",
    "precog": "docker.io/library/debian@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0",
}


def command(*args, timeout=30, check=True):
    result = subprocess.run(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, timeout=timeout)
    if check and result.returncode:
        raise RuntimeError(f"{args[0]} {args[1]}: {result.stdout[-4000:]}")
    return result.stdout.strip()


def cpu_set(spec):
    cpus = set()
    for item in spec.split(","):
        limits = [int(v) for v in item.split("-")]
        cpus.update(range(limits[0], limits[-1] + 1))
    return cpus


def verify_budget(values, cpu):
    quota, period = values["cpu.max"].split()
    if quota == "max" or int(quota) != int(period) * 2:
        raise RuntimeError(f"cpu.max does not configure two CPUs: {values['cpu.max']}")
    expect = {"cpuset.cpus.effective": {cpu, cpu + 1}, "memory.max": str(BUDGET),
              "memory.swap.max": "0"}
    for key, value in expect.items():
        actual = cpu_set(values[key]) if key.startswith("cpuset") else values[key]
        if actual != value:
            raise RuntimeError(f"{key} is {actual}; expected {value}")


def disk_guard(path, reserve):
    free = shutil.disk_usage(path).free
    if free < reserve * GIB:
        raise RuntimeError(f"filesystem has {free / GIB:.2f} GiB free; reserve is {reserve} GiB")
    return free


def fields(path):
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())}


class Deployment:
    def __init__(self, opts, work):
        self.opts = opts
        self.work = work
        self.run_id = uuid.uuid4().hex[:12]
        self.names, self.cgroups, self.specs = [], [], []
        self.token = ""
        self.ports = [opts.port + i for i in range(3)]
        self.nodes = [f"127.0.0.1:{p}" for p in self.ports]

    def start(self, i, args, env=None, entry=None):
        name = f"agent-bench-{self.run_id}-{i}"
        image = IMAGES[self.opts.broker]
        cpu = self.opts.first_cpu + i * 2
        config = ["--cpus", "2", "--cpuset-cpus", f"{cpu}-{cpu + 1}",
                  "--memory", str(BUDGET), "--memory-swap", str(BUDGET)]
        options = ["--label", f"org.aperiodic.agent-bench={self.run_id}", "--network", "host",
                   "--ulimit", "nofile=65536:65536", "--mount", f"type=bind,src={self.work},dst=/bench",
                   "--log-opt", "max-size=8m", "--log-opt", "max-file=2", *config]
        for key, value in (env or {}).items():
            options.extend(["-e", f"{key}={value}"])
        if entry:
            options += ["--entrypoint", entry]
        self.names.append(name)
        command("docker", "run", "-d", "--name", name, *options, image, *args, timeout=90)
        info = json.loads(command("docker", "inspect", name))[0]
        pid = info["State"]["Pid"]
        if not pid:
            raise RuntimeError(f"{name} exited during startup")
        data = Path(f"/proc/{pid}/cgroup").read_text()
        relative = next(line[3:] for line in data.splitlines() if line.startswith("0::"))
        group = Path("/sys/fs/cgroup") / relative.lstrip("/")
        limits = {f: (group / f).read_text().strip() for f in
                  ("cpu.max", "memory.max", "memory.swap.max", "cpuset.cpus.effective")}
        verify_budget(limits, cpu)
        self.cgroups.append(group)
        self.specs.append({"name": name, "image": image, "image_id": info["Image"], "limits": limits,
                           "argv": args, "environment": env or {}, "entrypoint": entry})

    def config(self, i, text, suffix="conf"):
        name = f"node{i}.{suffix}"
        (self.work / name).write_text(text)
        return f"/bench/{name}"

    def provision(self):
        broker = self.opts.broker
        port = self.opts.port
        for i in range(3):
            path = self.work / f"data{i}"
            path.mkdir()
            path.chmod(0o777)
        if broker == "precog":
            self.provision_precog()
        for i, endpoint in enumerate(self.nodes):
            if broker == "nats":
                routes = ", ".join(f"nats://127.0.0.1:{port+10+j}" for j in range(3) if j != i)
                conf = self.config(i, f"""server_name: node{i}
listen: {endpoint}
http: 127.0.0.1:{port+20+i}
jetstream {{ store_dir: "/bench/data{i}", sync_interval: always }}
cluster {{ name: agentbench, listen: 127.0.0.1:{port+10+i}, routes: [{routes}] }}
""")
                self.start(i, ["-c", conf])
            elif broker == "redis":
                replica = ["--replicaof", "127.0.0.1", str(port)] if i else []
                self.start(i, ["redis-server", "--bind", "127.0.0.1", "--port", str(port+i),
                               "--appendonly", "yes", "--appendfsync", "always", "--save", "",
                               "--auto-aof-rewrite-percentage", "0", "--dir", f"/bench/data{i}", *replica])
            elif broker == "kafka":
                votes = ",".join(f"{j+1}@127.0.0.1:{port+10+j}" for j in range(3))
                env = {"CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk", "KAFKA_NODE_ID": str(i+1),
                       "KAFKA_PROCESS_ROLES": "broker,controller",
                       "KAFKA_LISTENERS": f"PLAINTEXT://{endpoint},CONTROLLER://127.0.0.1:{port+10+i}",
                       "KAFKA_ADVERTISED_LISTENERS": f"PLAINTEXT://{endpoint}",
                       "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
                       "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER", "KAFKA_CONTROLLER_QUORUM_VOTERS": votes,
                       "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": "3", "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": "2",
                       "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "3",
                       "KAFKA_LOG_DIRS": f"/bench/data{i}", "KAFKA_HEAP_OPTS": "-Xms1024m -Xmx2048m",
                       "KAFKA_AUTO_CREATE_TOPICS_ENABLE": "false"}
                self.start(i, [], env)
            elif broker == "redpanda":
                seeds = ",".join(f"127.0.0.1:{port+10+j}" for j in range(3))
                conf = self.config(i, f"""redpanda:
  data_directory: /bench/data{i}
  node_id: {i}
  developer_mode: true
  admin:
    - address: 127.0.0.1
      port: {port+20+i}
""", "yaml")
                self.start(i, ["redpanda", "start", "--config", conf, "--smp", "2", "--memory", "4096M",
                               "--reserve-memory", "0M", "--overprovisioned", "--check=false",
                               "--kafka-addr", endpoint, "--advertise-kafka-addr", endpoint,
                               "--rpc-addr", f"127.0.0.1:{port+10+i}",
                               "--advertise-rpc-addr", f"127.0.0.1:{port+10+i}", "--seeds", seeds])
        self.wait_ready()
        return self.nodes

    def provision_precog(self):
        if not self.opts.precog_binary:
            raise RuntimeError("--precog-binary and --precog-revision are required")
        shutil.copy2(self.opts.precog_binary, self.work / "precog-node")
        command(str(self.opts.precog_binary), "init", "--dir", str(self.work), "--nodes", "3",
                "--base-port", str(self.opts.port), "--segment-mb", "64")
        self.token = json.loads((self.work / "cluster.json").read_text())["token"]
        for i in range(3):
            path = self.work / f"node-{i}.json"
            cfg = json.loads(path.read_text())
            cfg.update(data_dir=f"/bench/data{i}", target_copies=3, flush_delay_ms=0, dedup_window_ms=None)
            path.write_text(json.dumps(cfg))
            self.start(i, ["serve", "--config", f"/bench/node-{i}.json"], entry="/bench/precog-node")

    def wait_ready(self):
        deadline = time.monotonic() + 120
        for port in self.ports:
            while True:
                disk_guard(self.work, self.opts.reserve_gib)
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.25):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"broker port {port} never became ready") from None
                    if any(command("docker", "inspect", "-f", "{{.State.Running}}", n) != "true"
                           for n in self.names):
                        raise RuntimeError(f"a broker exited before port {port} was ready") from None
                    time.sleep(.5)
        time.sleep(2)
        if self.opts.broker == "redis":
            while True:
                info = command("docker", "exec", self.names[0], "redis-cli", "-p",
                               str(self.ports[0]), "INFO", "replication")
                if "connected_slaves:2" in info and info.count("state=online") == 2:
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("Redis replicas never synchronized")
                time.sleep(.5)

    def snapshot(self):
        return [{"cpu_us": fields(c / "cpu.stat")["usage_usec"],
                 "anon_mib": fields(c / "memory.stat")["anon"] / MIB,
                 "file_mib": fields(c / "memory.stat")["file"] / MIB,
                 "charged_mib": int((c / "memory.current").read_text()) / MIB,
                 "peak_mib": int((c / "memory.peak").read_text()) / MIB,
                 "oom_kills": fields(c / "memory.events")["oom_kill"]}
                for c in self.cgroups]

    def configs(self):
        rendered = {}
        for path in self.work.glob("node*.*"):
            text = path.read_text()
            if self.token:
                text = text.replace(self.token, "<generated>")
            rendered[path.name] = text
        return rendered

    def cleanup(self, row):
        logs = {}
        for name in reversed(self.names):
            try:
                logs[name] = command("docker", "logs", "--tail", "250", name, check=False)
                command("docker", "rm", "-fv", name)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                row.setdefault("cleanup_errors", []).append(str(exc))
        if "error" in row or "cleanup_errors" in row:
            row["broker_logs"] = logs


def measure(deployment, opts, nodes):
    args = [str(opts.driver), "-broker", opts.broker, "-endpoints", ",".join(nodes),
            "-namespace", opts.namespace, "-streams", str(opts.streams),
            "-rounds", str(opts.rounds), "-workers", str(opts.workers), "-seed", str(opts.seed),
            "-timeout", f"{opts.timeout}s"]
    env = {**os.environ, "AGENT_BENCH_PRECOG_TOKEN": deployment.token}
    start = time.monotonic()
    samples, phase, result = [], "prepare", None
    min_free = disk_guard(deployment.work, opts.reserve_gib)
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(["taskset", "-c", opts.client_cpus, *args], env=env,
                                   stdout=subprocess.PIPE, stderr=errors)
        try:
            with selectors.DefaultSelector() as select:
                select.register(process.stdout, selectors.EVENT_READ)
                pending = b""
                sample_at = start
                while True:
                    now = time.monotonic()
                    if now - start > opts.timeout + 15:
                        raise RuntimeError("load generator exceeded its deadline")
                    if now >= sample_at:
                        min_free = min(min_free, disk_guard(deployment.work, opts.reserve_gib))
                        samples.append({"seconds": now-start, "phase": phase, "nodes": deployment.snapshot()})
                        sample_at = now + .5
                    if not select.select(timeout=.25):
                        continue
                    more = os.read(process.stdout.fileno(), 65536)
                    if not more:
                        break
                    pending += more
                    while b"\n" in pending:
                        line, pending = pending.split(b"\n", 1)
                        record = json.loads(line)
                        if record["type"] == "phase":
                            phase = record["phase"]
                            if phase in ("measure", "done"):
                                samples.append({"seconds": time.monotonic()-start, "phase": phase,
                                                "nodes": deployment.snapshot()})
                        elif record["type"] == "result":
                            result = record
        finally:
            if process.poll() is None:
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
        if process.returncode or not result:
            errors.seek(0)
            raise RuntimeError(f"driver status {process.returncode}: {errors.read().decode(errors='replace')[-4000:]}")
    done = [s for s in samples if s["phase"] == "done"]
    end = deployment.snapshot()
    if any(n["oom_kills"] for n in end):
        raise RuntimeError("a broker was OOM-killed")
    load = [s for s in samples if s["phase"] == "measure"]
    if not load or not done:
        raise RuntimeError("measurement phase lacks boundary resource samples")
    seconds = result["result"]["seconds"]
    for i, node in enumerate(end):
        node["steady"] = {k: statistics.median(s["nodes"][i][k] for s in load[len(load)//2:])
                          for k in ("anon_mib", "file_mib", "charged_mib")}
        node["cpu_cores_average"] = (done[0]["nodes"][i]["cpu_us"] - load[0]["nodes"][i]["cpu_us"]) / 1e6 / seconds
    return {**result, "resources": end, "samples": samples, "disk_free_floor_bytes": min_free}


def options():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("broker", choices=IMAGES)
    p.add_argument("--streams", type=int, choices=(100, 1000, 10000, 50000), required=True)
    p.add_argument("--rounds", type=int)
    p.add_argument("--namespace", default="bench")
    p.add_argument("--seed", type=int, default=20261128)
    p.add_argument("--workers", type=int, default=128)
    p.add_argument("--driver", type=Path, default=ROOT / "bin/agent-bench")
    p.add_argument("--port", type=int, default=27310)
    p.add_argument("--first-cpu", type=int, default=2)
    p.add_argument("--client-cpus", default="8-11")
    p.add_argument("--data-root", type=Path, default=Path("/var/tmp"))
    p.add_argument("--reserve-gib", type=int, default=8)
    p.add_argument("--timeout", type=int, default=1200)
    p.add_argument("--precog-binary", type=Path)
    p.add_argument("--precog-revision")
    p.add_argument("--out", type=Path, required=True)
    opts = p.parse_args()
    if opts.rounds is None:
        opts.rounds = max(14, ((100000 + (opts.streams * 14) - 1) // (opts.streams * 14)) * 14)
    brokers = set(range(opts.first_cpu, opts.first_cpu + 6))
    clients = cpu_set(opts.client_cpus)
    if brokers & clients or not brokers | clients <= os.sched_getaffinity(0):
        p.error("broker and client CPUs must be available and disjoint")
    if opts.broker == "precog" and (not opts.precog_binary or
                                  not re.fullmatch("[0-9a-f]{40}", opts.precog_revision or "")):
        p.error("Precog needs a binary and its full source revision")
    if opts.reserve_gib < 1 or opts.rounds <= 0 or opts.timeout <= 0:
        p.error("reserve, rounds and timeout must be positive")
    if not re.fullmatch("[a-z][a-z0-9]{0,23}", opts.namespace):
        p.error("namespace must be lowercase ASCII alphanumeric, starting with a letter")
    if opts.out.exists():
        p.error("output already exists")
    return opts


@contextmanager
def exclusive_run(data_root):
    with (data_root / ".agent-broker-benchmarks.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def main():
    opts = options()
    with exclusive_run(opts.data_root):
        return run(opts)


def run(opts):
    row = {"schema": 1, "broker": opts.broker, "streams": opts.streams, "seed": opts.seed,
           "namespace": opts.namespace,
           "rounds": opts.rounds, "workers": opts.workers, "client_cpus": opts.client_cpus,
           "precog_revision": opts.precog_revision, "platform": platform.uname()._asdict(),
           "driver_sha256": hashlib.file_digest(opts.driver.open("rb"), "sha256").hexdigest(),
           "disk_free_start_bytes": disk_guard(opts.data_root, opts.reserve_gib)}
    if opts.precog_binary:
        with opts.precog_binary.open("rb") as binary:
            row["precog_binary_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
    opts.out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=opts.data_root, prefix="agent-bench-") as directory:
        work = Path(directory)
        work.chmod(0o755)
        deployment = Deployment(opts, work)
        try:
            row.update(measure(deployment, opts, deployment.provision()))
        except (OSError, RuntimeError, ValueError, KeyboardInterrupt, subprocess.TimeoutExpired) as exc:
            row["error"] = str(exc) or type(exc).__name__
        finally:
            row["containers"] = deployment.specs
            row["configs"] = deployment.configs()
            deployment.cleanup(row)
    row["disk_free_after_cleanup_bytes"] = shutil.disk_usage(opts.data_root).free
    with opts.out.open("x") as out:
        json.dump(row, out, indent=2)
        out.write("\n")
    print(opts.out, row.get("error", row.get("result", {}).get("events_per_second")), flush=True)
    return int("error" in row or "cleanup_errors" in row)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    raise SystemExit(main())
