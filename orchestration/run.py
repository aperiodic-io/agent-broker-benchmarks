#!/usr/bin/env python3
"""Run one isolated three-node benchmark and retain its evidence as JSON."""
import argparse
import hashlib
import ipaddress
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
from urllib.request import urlopen
from pathlib import Path
from contextlib import contextmanager
import fcntl

ROOT = Path(__file__).resolve().parents[1]
GIB = 1 << 30
MIB = 1 << 20
BUDGET = 8 * GIB
NATS_REVISION = "v2.15.4-RC.1"
NATS_BINARY_SHA256 = "e30e37238fb6e8b3ed1a43bfe20c6230e6dafc7220afac32722a1095bb785e84"
DEBIAN = "docker.io/library/debian@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0"
IMAGES = {
    "nats": DEBIAN,
    "redis": "docker.io/library/redis@sha256:987c376c727652f99625c7d205a1cba3cb2c53b92b0b62aade2bd48ee1593232",
    "redpanda": "redpandadata/redpanda@sha256:9a47c1f8d6736f98fa2616f6f0b715c051cb0bdac1a1176e38321bf45a5b572d",
    "kafka": "apache/kafka@sha256:bff074a5d0051dbc0bbbcd25b045bb1fe84833ec0d3c7c965d1797dd289ec88f",
    "precog": DEBIAN,
    "iggy": "apache/iggy@sha256:b35fc2841964f2962a5f164d33b3ae3a9de99a66920defd3cd8a1c039470602d",
    "rabbitmq": "docker.io/library/rabbitmq@sha256:b736d649308e1b3e1a116c3f36986b605ee3d03e88f10166be2900083d2e63f2",
    "pulsar": "apachepulsar/pulsar@sha256:c30ad1646e00b2a7c9e89de949a91b6506afc5f1bd3f402a23eefc46990def88",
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


def disk_guard(path, reserve, docker_root):
    available = []
    for location in (path, docker_root):
        free = shutil.disk_usage(location).free
        if free < reserve * GIB:
            raise RuntimeError(f"{location} has {free / GIB:.2f} GiB free; reserve is {reserve} GiB")
        available.append(free)
    return min(available)


def fields(path):
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())}


class Deployment:
    def __init__(self, opts, work):
        self.opts = opts
        self.work = work
        self.run_id = uuid.uuid4().hex[:12]
        self.names, self.cgroups, self.specs = [], [], []
        self.config_paths = []
        self.token = ""
        self.network = None
        self.readiness = {}
        self.ports = [opts.port + i for i in range(3)]
        self.nodes = [f"127.0.0.1:{p}" for p in self.ports]

    def start(self, i, args, env=None, entry=None, security=None, ip=None):
        name = f"agent-bench-{self.run_id}-{i}"
        image = IMAGES[self.opts.broker]
        cpu = self.opts.first_cpu + i * 2
        config = ["--cpus", "2", "--cpuset-cpus", f"{cpu}-{cpu + 1}",
                  "--memory", str(BUDGET), "--memory-swap", str(BUDGET)]
        options = ["--label", f"org.aperiodic.agent-bench={self.run_id}", "--network", self.network or "host",
                   "--ulimit", "nofile=65536:65536", "--mount", f"type=bind,src={self.work},dst=/bench",
                   "--log-opt", "max-size=8m", "--log-opt", "max-file=2", *config]
        if ip:
            options += ["--ip", ip, "--hostname", f"node{i}"]
        elif self.network:
            options += ["--hostname", f"node{i}", "--network-alias", f"node{i}",
                        "--publish", f"127.0.0.1:{self.ports[i]}:5672",
                        "--mount", f"type=bind,src={self.work}/data{i},dst=/var/lib/rabbitmq"]
        for key, value in (env or {}).items():
            options.extend(["-e", f"{key}={value}"])
        if security:
            options.extend(["--security-opt", security])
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
        redacted = {k: "<generated>" if k.endswith(("PASSWORD", "PASS", "SECRET")) else v
                    for k, v in (env or {}).items()}
        self.specs.append({"name": name, "image": image, "image_id": info["Image"], "limits": limits,
                           "argv": args, "environment": redacted, "entrypoint": entry,
                           "security_opt": security, "private_ip": ip})

    def config(self, i, text, suffix="conf", folder=""):
        name = f"node{i}.{suffix}"
        path = self.work / folder / name
        path.write_text(text)
        self.config_paths.append(path)
        return f"/bench/{path.relative_to(self.work)}"

    def provision(self):
        broker = self.opts.broker
        port = self.opts.port
        for i in range(3):
            path = self.work / f"data{i}"
            path.mkdir()
            path.chmod(0o777)
        if broker == "precog":
            self.provision_precog()
        if broker == "nats":
            shutil.copy2(self.opts.nats_binary, self.work / "nats-server")
        if broker == "iggy":
            self.provision_iggy()
        if broker == "rabbitmq":
            self.provision_rabbitmq()
        if broker == "pulsar":
            self.provision_pulsar()
        for i, endpoint in enumerate(self.nodes):
            if broker == "nats":
                routes = ", ".join(f"nats://127.0.0.1:{port+10+j}" for j in range(3) if j != i)
                conf = self.config(i, f"""server_name: node{i}
listen: {endpoint}
http: 127.0.0.1:{port+20+i}
jetstream {{ store_dir: "/bench/data{i}", sync_interval: always }}
cluster {{ name: agentbench, listen: 127.0.0.1:{port+10+i}, routes: [{routes}] }}
""")
                self.start(i, ["-c", conf], entry="/bench/nats-server")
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
                seeds = ["--seeds", f"127.0.0.1:{port+10}"] if i else []
                conf = self.config(i, f"""redpanda:
  data_directory: /bench/data{i}
  node_id: {i}
  developer_mode: false
  admin:
    - address: 127.0.0.1
      port: {port+20+i}
""", "yaml", folder=f"data{i}")
                os.chown(self.work / f"data{i}" / f"node{i}.yaml", 101, 101)
                self.start(i, ["redpanda", "start", "--config", conf, "--smp", "2", "--memory", "4096M",
                               "--reserve-memory", "0M", "--overprovisioned", "--check=false",
                               "--unsafe-bypass-fsync=false",
                               "--kafka-addr", endpoint, "--advertise-kafka-addr", endpoint,
                               "--rpc-addr", f"127.0.0.1:{port+10+i}",
                               "--advertise-rpc-addr", f"127.0.0.1:{port+10+i}", *seeds])
        self.wait_ready()
        return self.nodes

    def create_bridge(self, static_ips=False):
        network = f"agent-bench-{self.run_id}"
        command("docker", "network", "create", "--label", f"org.aperiodic.agent-bench={self.run_id}", network)
        self.network = network
        config = json.loads(command("docker", "network", "inspect", network))[0]["IPAM"]["Config"]
        subnet = ipaddress.ip_network(config[0]["Subnet"])
        if static_ips:
            command("docker", "network", "rm", network)
            command("docker", "network", "create", "--label", f"org.aperiodic.agent-bench={self.run_id}",
                    "--subnet", str(subnet), network)
        return [str(subnet.network_address + i + 10) for i in range(3)]

    def provision_pulsar(self):
        ips = self.create_bridge(static_ips=True)
        self.nodes = [f"{ip}:6650" for ip in ips]
        peers = ",".join(f"{ip}:2181" for ip in ips)
        roster = "\n".join(f"server.{i+1}={ip}:2888:3888" for i, ip in enumerate(ips))
        script = self.work / "pulsar-node.sh"
        shutil.copy2(ROOT / "orchestration/pulsar-node.sh", script)
        self.config_paths.append(script)
        for i, ip in enumerate(ips):
            data = self.work / f"data{i}"
            zk = data / "zk"
            zk.mkdir()
            zk.chmod(0o777)
            (zk / "myid").write_text(str(i+1) + "\n")
            self.config(i, f"""tickTime=1000
initLimit=15
syncLimit=5
dataDir=/bench/data{i}/zk
clientPort=2181
4lw.commands.whitelist=srvr
admin.enableServer=false
{roster}
""", "zookeeper")
            self.config(i, f"""metadataServiceUri=metadata-store:zk:{peers}
advertisedAddress={ip}
journalDirectory=/bench/data{i}/journal
ledgerDirectories=/bench/data{i}/ledger
journalSyncData=true
httpServerEnabled=false
""", "bookie")
            self.config(i, f"""clusterName=agentbench
metadataStoreUrl=zk:{peers}
configurationMetadataStoreUrl=zk:{peers}
advertisedAddress={ip}
brokerServicePort=6650
webServicePort=8080
managedLedgerDefaultEnsembleSize=3
managedLedgerDefaultWriteQuorum=3
managedLedgerDefaultAckQuorum=2
allowAutoTopicCreation=false
""", "broker")
            self.start(i, ["/bench/pulsar-node.sh", str(i)],
                       {"PULSAR_EXTRA_OPTS": "-XX:ActiveProcessorCount=2"},
                       entry="/bin/bash", ip=ip)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
            try:
                with socket.create_connection((ips[0], 2181), timeout=1) as probe:
                    probe.sendall(b"srvr")
                    if b"Mode:" in probe.recv(4096):
                        break
            except OSError:
                pass
            time.sleep(.5)
        else:
            raise RuntimeError("Pulsar ZooKeeper quorum never became ready")
        command("docker", "exec", "-e", "PULSAR_MEM=-Xmx256m -XX:MaxDirectMemorySize=128m",
                self.names[0], "bin/pulsar", "initialize-cluster-metadata",
                "--cluster", "agentbench", "--metadata-store", f"zk:{peers}",
                "--configuration-metadata-store", f"zk:{peers}",
                "--web-service-url", f"http://{ips[0]}:8080",
                "--broker-service-url", f"pulsar://{ips[0]}:6650", timeout=90)
        (self.work / "pulsar-metadata-ready").touch()

    def provision_rabbitmq(self):
        self.create_bridge()
        self.token = uuid.uuid4().hex
        cookie = uuid.uuid4().hex
        text = """cluster_formation.peer_discovery_backend = classic_config
cluster_formation.classic_config.nodes.1 = rabbit@node0
cluster_formation.classic_config.nodes.2 = rabbit@node1
cluster_formation.classic_config.nodes.3 = rabbit@node2
disk_free_limit.absolute = 1GB
"""
        config = self.config(0, text)
        for i in range(3):
            secret = self.work / f"data{i}" / ".erlang.cookie"
            secret.write_text(cookie)
            secret.chmod(0o400)
            self.start(i, [], {"RABBITMQ_CONFIG_FILE": config, "RABBITMQ_NODENAME": f"rabbit@node{i}",
                               "RABBITMQ_DEFAULT_USER": "agentbench", "RABBITMQ_DEFAULT_PASS": self.token,
                               "RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS": "+S 2:2"})

    def provision_iggy(self):
        self.token = uuid.uuid4().hex
        secret = uuid.uuid4().hex
        conf = """[cluster]
enabled = true
name = "agentbench"
[cluster.auth]
enabled = true
"""
        port = self.opts.port
        for i in range(3):
            conf += f"""
[[cluster.nodes]]
name = "node{i}"
ip = "127.0.0.1"
replica_id = {i}
ports = {{ tcp = {port+i}, tcp_replica = {port+10+i}, http = {port+20+i}, quic = {port+30+i}, websocket = {port+40+i} }}
"""
        config = self.config(0, conf, "toml")
        for i in range(3):
            env = {"IGGY_CONFIG_PATH": config, "IGGY_PATH": f"/bench/data{i}",
                   "IGGY_ROOT_USERNAME": "agentbench", "IGGY_ROOT_PASSWORD": self.token,
                   "IGGY_CLUSTER_AUTH_SHARED_SECRET": secret}
            self.start(i, ["--replica-id", str(i)], env, security="seccomp=unconfined")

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
            self.config_paths.append(path)
            self.start(i, ["serve", "--config", f"/bench/node-{i}.json"], entry="/bench/precog-node")

    def wait_ready(self):
        deadline = time.monotonic() + 120
        for endpoint in self.nodes:
            host, port = endpoint.split(":")
            while True:
                disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
                try:
                    with socket.create_connection((host, int(port)), timeout=.25):
                        break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError(f"broker port {port} never became ready") from None
                    if any(command("docker", "inspect", "-f", "{{.State.Running}}", n) != "true"
                           for n in self.names):
                        raise RuntimeError(f"a broker exited before port {port} was ready") from None
                    time.sleep(.5)
        time.sleep(2)
        if self.opts.broker == "pulsar":
            hosts = [endpoint.split(":")[0] for endpoint in self.nodes]
            while time.monotonic() < deadline:
                disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
                try:
                    with urlopen(f"http://{hosts[0]}:8080/admin/v2/brokers/agentbench", timeout=1) as response:
                        members = json.load(response)
                    if all(f"{host}:8080" in members for host in hosts):
                        self.readiness["brokers"] = members
                        break
                except (OSError, ValueError):
                    pass
                time.sleep(.5)
            else:
                raise RuntimeError("Pulsar web APIs did not report all three brokers")
            env = "PULSAR_MEM=-Xmx256m -XX:MaxDirectMemorySize=128m"
            node = self.names[0]
            args = ["docker", "exec", "-e", env, node, "bin/pulsar-admin", "--admin-url",
                    f"http://{self.nodes[0].split(':')[0]}:8080"]
            command(*args, "namespaces", "set-persistence", "--bookkeeper-ensemble", "3",
                    "--bookkeeper-write-quorum", "3", "--bookkeeper-ack-quorum", "2",
                    "public/default", timeout=30)
            members = command(*args, "bookies", "list-bookies", timeout=30)
            if any(host not in members for host in hosts):
                raise RuntimeError(f"three bookies must be active: {members}")
            self.readiness["bookies"] = members
        if self.opts.broker == "rabbitmq":
            while time.monotonic() < deadline:
                disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
                status = command("docker", "exec", self.names[0], "rabbitmqctl", "cluster_status",
                                 "--formatter", "json", timeout=10, check=False)
                try:
                    running = json.loads(status).get("running_nodes", [])
                except ValueError:
                    running = []
                if set(running) == {f"rabbit@node{i}" for i in range(3)}:
                    self.readiness["running_nodes"] = running
                    break
                time.sleep(.5)
            else:
                raise RuntimeError(f"RabbitMQ cluster expected three running members: {status[-4000:]}")
        if self.opts.broker == "redis":
            while True:
                info = command("docker", "exec", self.names[0], "redis-cli", "-p",
                               str(self.ports[0]), "INFO", "replication")
                if "connected_slaves:2" in info and info.count("state=online") == 2:
                    self.readiness["online_replicas"] = 2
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
        for path in self.config_paths:
            text = path.read_text()
            if self.token:
                text = text.replace(self.token, "<generated>")
            rendered[str(path.relative_to(self.work))] = text
        return rendered

    def cleanup(self, row):
        logs = {}
        for name in reversed(self.names):
            try:
                logs[name] = command("docker", "logs", "--tail", "250", name, check=False)
                command("docker", "rm", "-fv", name)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                row.setdefault("cleanup_errors", []).append(str(exc))
        if self.network:
            try:
                command("docker", "network", "rm", self.network)
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as exc:
                row.setdefault("cleanup_errors", []).append(str(exc))
        if "error" in row or "cleanup_errors" in row:
            row["broker_logs"] = logs


def measure(deployment, opts, nodes):
    args = [str(opts.driver), "-broker", opts.broker, "-endpoints", ",".join(nodes),
            "-namespace", opts.namespace, "-streams", str(opts.streams),
            "-rounds", str(opts.rounds), "-workers", str(opts.workers), "-seed", str(opts.seed),
            "-timeout", f"{opts.timeout}s"]
    env = {**os.environ, "AGENT_BENCH_TOKEN": deployment.token}
    start = time.monotonic()
    samples, phase, result = [], "prepare", None
    min_free = disk_guard(deployment.work, opts.reserve_gib, opts.docker_root)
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
                        min_free = min(min_free, disk_guard(deployment.work, opts.reserve_gib, opts.docker_root))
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
    p.add_argument("--timeout", type=int, default=3600)
    p.add_argument("--precog-binary", type=Path)
    p.add_argument("--precog-revision")
    p.add_argument("--nats-binary", type=Path, default=ROOT / "bin/nats-server")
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
    if opts.broker == "nats":
        if not opts.nats_binary.is_file() or sha256sum(opts.nats_binary) != NATS_BINARY_SHA256:
            p.error("NATS needs the pinned Linux amd64 binary from sh orchestration/fetch-nats.sh")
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


def sha256sum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def run(opts):
    opts.docker_root = Path(command("docker", "info", "--format", "{{.DockerRootDir}}"))
    if not opts.docker_root.is_absolute():
        raise RuntimeError("Docker must report a local absolute data directory")
    row = {"schema": 1, "broker": opts.broker, "streams": opts.streams, "seed": opts.seed,
           "namespace": opts.namespace,
           "rounds": opts.rounds, "workers": opts.workers, "client_cpus": opts.client_cpus,
           "precog_revision": opts.precog_revision, "platform": platform.uname()._asdict(),
           "driver_sha256": sha256sum(opts.driver),
           "disk_free_start_bytes": disk_guard(opts.data_root, opts.reserve_gib, opts.docker_root)}
    if opts.broker == "precog":
        row["precog_binary_sha256"] = sha256sum(opts.precog_binary)
    if opts.broker == "nats":
        row["nats_revision"] = NATS_REVISION
        row["nats_binary_sha256"] = NATS_BINARY_SHA256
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
            row["readiness"] = deployment.readiness
            deployment.cleanup(row)
    row["disk_free_after_cleanup_bytes"] = min(shutil.disk_usage(p).free
                                                for p in (opts.data_root, opts.docker_root))
    with opts.out.open("x") as out:
        json.dump(row, out, indent=2)
        out.write("\n")
    print(opts.out, row.get("error", row.get("result", {}).get("events_per_second")), flush=True)
    return int("error" in row or "cleanup_errors" in row)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    raise SystemExit(main())
