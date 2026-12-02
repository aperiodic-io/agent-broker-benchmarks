#!/usr/bin/env python3
"""Run one isolated three-node benchmark and retain its evidence as JSON."""
import argparse
import hashlib
import hmac
import ipaddress
import json
import os
import platform
import re
import resource
import selectors
import shutil
import signal
import socket
import statistics
import subprocess
import tempfile
import time
import uuid
from urllib.request import ProxyHandler, Request, build_opener, urlopen
from pathlib import Path
from contextlib import contextmanager
import fcntl

ROOT = Path(__file__).resolve().parents[1]
GIB = 1 << 30
MIB = 1 << 20
BUDGET = 8 * GIB
# --smoke: an unpinned, cgroup v1 deployment for checking that every broker runs.
# Brokers keep their arguments and durability settings; the budget does not
# match the published matrix, so the audit refuses smoke rows.
SMOKE_BUDGET = 4608 * MIB
EPISODE = "agent-episode-v1"
TIMED = ("agent-paced-v1", "agent-burst-v1", "agent-deltas-v1")
PROFILES = (EPISODE, *TIMED)
NATS_REVISION = "v2.15.4-RC.1"
NATS_BINARY_SHA256 = "e30e37238fb6e8b3ed1a43bfe20c6230e6dafc7220afac32722a1095bb785e84"
DEBIAN = "docker.io/library/debian@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0"
IMAGES = {
    "nats": DEBIAN,
    "redis": "docker.io/library/redis@sha256:987c376c727652f99625c7d205a1cba3cb2c53b92b0b62aade2bd48ee1593232",
    "redpanda": "redpandadata/redpanda@sha256:260532f70fd840bf2159106bd4ef900f199c1f5ca2a23cb362642320513b90f5",
    "kafka": "apache/kafka@sha256:bff074a5d0051dbc0bbbcd25b045bb1fe84833ec0d3c7c965d1797dd289ec88f",
    "precog": DEBIAN,
    "precog6": DEBIAN,
    "iggy": "apache/iggy@sha256:b35fc2841964f2962a5f164d33b3ae3a9de99a66920defd3cd8a1c039470602d",
    "rabbitmq": "docker.io/library/rabbitmq@sha256:b736d649308e1b3e1a116c3f36986b605ee3d03e88f10166be2900083d2e63f2",
    "pulsar": "apachepulsar/pulsar@sha256:c30ad1646e00b2a7c9e89de949a91b6506afc5f1bd3f402a23eefc46990def88",
    "robustmq": "ghcr.io/robustmq/robustmq@sha256:d2b22aa7320e8d8b2b4b512c57aeeb9d4fe3d98b132796aafd6c25e388641de9",
    "artemis": "apache/activemq-artemis@sha256:8e226a9885333ea5140cbedca49ee2db9bd5a59bee80844f8cf984f8e5173276",
    "valkey": "valkey/valkey@sha256:d827e7f7552cdee40cc7482dbae9da020f42bc47669af6f71182a4ef76a22773",
    "postgres": "docker.io/library/postgres@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328",
    # s2-lite and Silo binaries run on the Debian base; they are copied out of
    # these pinned images at provisioning (S2_IMAGE, SILO_IMAGE).
    "s2lite": DEBIAN,
}


def is_precog(broker):
    return broker in ("precog", "precog6")


def node_count(broker):
    """Broker nodes a cluster runs: three, or six for precog6."""
    return 6 if broker == "precog6" else 3


S2_IMAGE = "ghcr.io/s2-streamstore/s2@sha256:8bd9d986dbaf85602cf263c02b35cf6c6c3149763425fee6bd0dd09ce8e2f249"
SILO_IMAGE = "pgsty/silo@sha256:c20d112390b9a9ce8c11b8af95ad35bcaa62f4759663c09c936cd8d2b511f329"
S2LITE_BUCKET = "s2lite"
POSTGRES_CONNECTIONS = 300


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


def verify_budget(values, cpu, cpus=2):
    quota, period = values["cpu.max"].split()
    if quota == "max" or int(quota) != int(period) * cpus:
        raise RuntimeError(f"cpu.max does not configure {cpus} CPUs: {values['cpu.max']}")
    expect = {"cpuset.cpus.effective": set(range(cpu, cpu + cpus)), "memory.max": str(BUDGET),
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


def smoke_cgroup(relative):
    root = Path("/sys/fs/cgroup")
    return {kind: root / kind / relative.lstrip("/") for kind in ("cpu", "cpuacct", "cpuset", "memory")}


def smoke_sample(group):
    memory = fields(group["memory"] / "memory.stat")
    return {"cpu_us": int((group["cpuacct"] / "cpuacct.usage").read_text()) // 1000,
            "cpu_throttled_us": fields(group["cpu"] / "cpu.stat").get("throttled_time", 0) // 1000,
            "anon_mib": memory["rss"] / MIB,
            "file_mib": memory["cache"] / MIB,
            "charged_mib": int((group["memory"] / "memory.usage_in_bytes").read_text()) / MIB,
            "peak_mib": int((group["memory"] / "memory.max_usage_in_bytes").read_text()) / MIB,
            "oom_kills": fields(group["memory"] / "memory.oom_control").get("oom_kill", 0)}


def host_pressure():
    return {name: Path(f"/proc/pressure/{name}").read_text().strip()
            for name in ("cpu", "io", "memory") if Path(f"/proc/pressure/{name}").exists()}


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
        self.count = node_count(opts.broker)
        self.ports = [opts.port + i for i in range(self.count)]
        self.nodes = [f"127.0.0.1:{p}" for p in self.ports]

    def start(self, i, args, env=None, entry=None, security=None, ip=None, directory=None):
        disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
        name = f"agent-bench-{self.run_id}-{i}"
        image = IMAGES[self.opts.broker]
        cpus = self.opts.node_cpus
        cpu = self.opts.first_cpu + i * cpus
        config = ["--cpus", str(cpus), "--cpuset-cpus", f"{cpu}-{cpu + cpus - 1}",
                  "--memory", str(BUDGET), "--memory-swap", str(BUDGET)]
        if self.opts.smoke:
            config = ["--cpus", str(cpus), "--memory", str(SMOKE_BUDGET), "--memory-swap", str(SMOKE_BUDGET)]
        files = min(65536, resource.getrlimit(resource.RLIMIT_NOFILE)[1]) if self.opts.smoke else 65536
        options = ["--label", f"org.aperiodic.agent-bench={self.run_id}", "--network", self.network or "host",
                   "--ulimit", f"nofile={files}:{files}", "--mount", f"type=bind,src={self.work},dst=/bench",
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
        if directory:
            options += ["--workdir", directory]
        self.names.append(name)
        command("docker", "run", "-d", "--name", name, *options, image, *args, timeout=90)
        info = json.loads(command("docker", "inspect", name))[0]
        pid = info["State"]["Pid"]
        if not pid:
            raise RuntimeError(f"{name} exited during startup")
        data = Path(f"/proc/{pid}/cgroup").read_text()
        relative = next(line[3:] for line in data.splitlines() if line.startswith("0::"))
        if self.opts.smoke:
            group = smoke_cgroup(relative)
            limits = {"cpu.max": f"{group['cpu'].joinpath('cpu.cfs_quota_us').read_text().strip()} "
                                 f"{group['cpu'].joinpath('cpu.cfs_period_us').read_text().strip()}",
                      "memory.max": group["memory"].joinpath("memory.limit_in_bytes").read_text().strip(),
                      "memory.swap.max": str(int(group["memory"].joinpath("memory.memsw.limit_in_bytes")
                                                 .read_text()) - int(group["memory"].joinpath(
                                                     "memory.limit_in_bytes").read_text())),
                      "cpuset.cpus.effective": group["cpuset"].joinpath("cpuset.effective_cpus").read_text().strip()}
            if limits["memory.max"] != str(SMOKE_BUDGET) or limits["memory.swap.max"] != "0":
                raise RuntimeError(f"smoke memory limits not applied: {limits}")
        else:
            group = Path("/sys/fs/cgroup") / relative.lstrip("/")
            limits = {f: (group / f).read_text().strip() for f in
                      ("cpu.max", "memory.max", "memory.swap.max", "cpuset.cpus.effective")}
            verify_budget(limits, cpu, cpus)
        self.cgroups.append(group)
        redacted = {k: "<generated>" if k.endswith(("PASSWORD", "PASS", "SECRET", "SECRET_ACCESS_KEY")) else v
                    for k, v in (env or {}).items()}
        self.specs.append({"name": name, "node_index": i, "image": image, "image_id": info["Image"], "limits": limits,
                           "argv": args, "environment": redacted, "entrypoint": entry,
                           "security_opt": security, "private_ip": ip, "workdir": directory})

    def config(self, i, text, suffix="conf", folder=""):
        name = f"node{i}.{suffix}"
        path = self.work / folder / name
        path.write_text(text)
        self.config_paths.append(path)
        return f"/bench/{path.relative_to(self.work)}"

    def provision(self):
        broker = self.opts.broker
        port = self.opts.port
        for i in range(self.count):
            path = self.work / f"data{i}"
            path.mkdir()
            path.chmod(0o777)
        if is_precog(broker):
            self.provision_precog()
        if broker == "nats":
            shutil.copy2(self.opts.nats_binary, self.work / "nats-server")
        if broker == "iggy":
            self.provision_iggy()
        if broker == "rabbitmq":
            self.provision_rabbitmq()
        if broker == "pulsar":
            self.provision_pulsar()
        if broker == "robustmq":
            self.provision_robustmq()
        if broker == "artemis":
            self.provision_artemis()
        if broker == "s2lite":
            self.provision_s2lite()
        if broker == "postgres":
            self.provision_postgres()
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
            elif broker in ("redis", "valkey"):
                replica = ["--replicaof", "127.0.0.1", str(port)] if i else []
                self.start(i, [f"{broker}-server", "--bind", "127.0.0.1", "--port", str(port+i),
                               "--appendonly", "yes", "--appendfsync", "always", "--save", "",
                               "--no-appendfsync-on-rewrite", "no",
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
                self.start(i, ["redpanda", "start", "--config", conf, "--smp", str(self.opts.node_cpus), "--memory", "4096M",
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

    def provision_robustmq(self):
        filesystem = command("findmnt", "-T", str(self.work), "-n", "-o", "FSTYPE")
        if filesystem != "ext4":
            raise RuntimeError(f"RobustMQ synchronous inode profile requires ext4, got {filesystem}")
        ips = self.create_bridge(static_ips=True)
        self.nodes = [f"{ip}:9092" for ip in ips]
        peers = ", ".join(f'{i+1} = "{ip}:1228"' for i, ip in enumerate(ips))
        for i, ip in enumerate(ips):
            data = self.work / f"data{i}"
            command("chattr", "+S", str(data))
            log_dir = self.work / f"log{i}"
            log_dir.mkdir()
            log_dir.chmod(0o777)
            conf = self.config(i, f"""cluster_name = "agentbench"
broker_id = {i+1}
broker_ip = "{ip}"
roles = ["meta", "broker", "engine"]
grpc_port = 1228
http_port = 58080
meta_addrs = {{ {peers} }}
data_path = "/bench/data{i}/meta"

[log]
log_config = "/robustmq/config/logger.toml"
log_path = "/bench/log{i}"

[broker_network]
accept_thread_num = 1
handler_thread_num = 2
queue_size = 5000
tls_cert = "/robustmq/config/certs/cert.pem"
tls_key = "/robustmq/config/certs/key.pem"

[meta_runtime]
meta_worker_threads = 2

[runtime]
server_worker_threads = 2

[mqtt_runtime]
broker_worker_threads = 2

[storage_runtime]
tcp_port = 1779
max_segment_size = 1073741824
data_path = ["/bench/data{i}/engine"]
io_thread_num = 2
replica_fetch_max_wait_ms = 5
replica_fetch_backoff_ms = 25

[kafka_runtime]
tcp_port = 9092
""", "toml")
            self.start(i, [f"--conf={conf}"], ip=ip)
            # The first meta node forms the initial cluster on its own. Early
            # simultaneous registrations can race the internal topic bootstrap.
            self.wait_listener(self.nodes[i], time.monotonic() + 45)

    def verify_robustmq_inodes(self):
        counts = []
        for i in range(3):
            data = self.work / f"data{i}"
            files = sorted(p for p in data.rglob("*") if p.is_file())
            if not files or any(p.is_symlink() for p in files):
                raise RuntimeError(f"RobustMQ node {i} expected local data files only")
            argv = ["lsattr", "-d", str(data), *(str(p) for p in files)]
            flags = [line.split()[0] for line in command(*argv).splitlines()]
            if len(flags) != 1 + len(files) or any("S" not in flag for flag in flags):
                raise RuntimeError(f"RobustMQ node {i} has data inodes without synchronous writes")
            counts.append(len(files))
        self.readiness["ext4_sync_inode_files_per_node"] = counts

    def verify_rabbitmq_membership(self):
        result = command("docker", "exec", self.names[0], "rabbitmqctl", "list_queues",
                         "name", "type", "members", "online", "--formatter", "json", timeout=30)
        queues = json.loads(result)
        expected = {f"agent-{self.opts.namespace}-{i:02d}" for i in range(12)}
        if self.opts.followers:
            expected |= {name + "-b" for name in expected}
        members = {f"rabbit@node{i}" for i in range(3)}
        if {queue["name"] for queue in queues} != expected or any(
            queue["type"] != "quorum" or set(queue["members"]) != members or set(queue["online"]) != members
            for queue in queues
        ):
            raise RuntimeError(f"RabbitMQ quorum membership mismatch: {queues}")
        self.readiness["quorum_queues"] = queues

    def provision_artemis(self):
        ips = self.create_bridge(static_ips=True)
        self.nodes = [f"{ip}:5672" for ip in ips]
        addresses = "\n".join(
            f'      <address name="{name}"><anycast><queue name="{name}"><durable>true</durable></queue></anycast></address>'
            for name in ["agent-check", *(f"agent-{i:02d}" for i in range(12))])
        if self.opts.followers:
            addresses = "\n".join([
                '      <address name="agent-check"><anycast><queue name="agent-check"><durable>true</durable></queue></anycast></address>',
                *(f'      <address name="{name}"><multicast><queue name="{name}"><durable>true</durable></queue>'
                  f'<queue name="{name}-b"><durable>true</durable></queue></multicast></address>'
                  for name in (f"agent-{i:02d}" for i in range(12))),
            ])
        mirrors = "\n".join(
            f"""      <amqp-connection name="mirror{i}" uri="tcp://{ip}:5672" retry-interval="250">
        <mirror sync="true" message-acknowledgements="false" queue-creation="false" queue-removal="false"/>
      </amqp-connection>""" for i, ip in enumerate(ips) if i)
        for i in (1, 2, 0):
            folder = self.work / f"data{i}" / "etc-override"
            folder.mkdir()
            config = folder / "broker.xml"
            connections = "" if i else f"<broker-connections>\n{mirrors}\n    </broker-connections>"
            config.write_text(f"""<?xml version="1.0" encoding="UTF-8"?>
<configuration xmlns="urn:activemq">
  <core xmlns="urn:activemq:core">
    <name>agentbench-{i}</name>
    <persistence-enabled>true</persistence-enabled>
    <security-enabled>false</security-enabled>
    <journal-type>NIO</journal-type>
    <journal-datasync>true</journal-datasync>
    <journal-sync-transactional>true</journal-sync-transactional>
    <journal-sync-non-transactional>true</journal-sync-non-transactional>
    <min-disk-free>{self.opts.reserve_gib}GiB</min-disk-free>
    <acceptors><acceptor name="amqp">tcp://0.0.0.0:5672?protocols=AMQP</acceptor></acceptors>
    {connections}
    <addresses>
{addresses}
    </addresses>
  </core>
</configuration>
""")
            self.config_paths.append(config)
            self.start(i, ["run"], {"JAVA_ARGS": "-Xms256m -Xmx2048m -XX:ActiveProcessorCount=2"},
                       ip=ips[i], directory=f"/bench/data{i}")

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

    def provision_postgres(self):
        self.token = uuid.uuid4().hex
        port = self.opts.port
        primary = self.work / "postgres-primary.conf"
        primary.write_text(f"""# agent-broker-benchmarks: durable quorum commit on 2 of 3 nodes
fsync = on
full_page_writes = on
synchronous_commit = on
synchronous_standby_names = 'ANY 1 (node1, node2)'
wal_level = replica
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
max_connections = {POSTGRES_CONNECTIONS}
shared_buffers = 1GB
max_wal_size = 4GB
""")
        self.config_paths.append(primary)
        script = self.work / "postgres-node.sh"
        shutil.copy2(ROOT / "orchestration/postgres-node.sh", script)
        self.config_paths.append(script)
        for i in range(3):
            self.start(i, ["/bench/postgres-node.sh", str(i), str(port + i), str(port)],
                       {"POSTGRES_PASSWORD": self.token}, entry="/bin/bash")
            if i == 0:
                self.wait_listener(self.nodes[0], time.monotonic() + 60)

    def provision_s2lite(self):
        ips = self.create_bridge(static_ips=True)
        self.token = uuid.uuid4().hex
        binaries = {}
        # s2-lite's HTTP client needs a CA bundle to build, even for plain HTTP; take the image's own.
        for image, source, name in ((S2_IMAGE, "/app/s2", "s2"), (SILO_IMAGE, "/usr/bin/silo", "silo"),
                                    (S2_IMAGE, "/etc/ssl/certs/ca-certificates.crt", "s2-ca-certificates.crt")):
            container = command("docker", "create", image, timeout=90)
            try:
                command("docker", "cp", f"{container}:{source}", str(self.work / name), timeout=90)
            finally:
                command("docker", "rm", container)
            binaries[name] = {"image": image, "sha256": sha256sum(self.work / name)}
        self.readiness["binaries"] = binaries
        script = self.work / "s2lite-node.sh"
        shutil.copy2(ROOT / "orchestration/s2lite-node.sh", script)
        self.config_paths.append(script)
        endpoints = " ".join(f"http://{ip}:9000/bench/data{i}" for i, ip in enumerate(ips))
        storage = {"SILO_ENDPOINTS": endpoints, "MINIO_ROOT_USER": "agentbench", "MINIO_ROOT_PASSWORD": self.token,
                   "MINIO_STORAGE_CLASS_STANDARD": "EC:1", "MINIO_BROWSER": "off"}
        lite = {"S2LITE_BUCKET": S2LITE_BUCKET, "AWS_ENDPOINT_URL_S3": f"http://{ips[0]}:9000",
                "AWS_ACCESS_KEY_ID": "agentbench", "AWS_SECRET_ACCESS_KEY": self.token, "AWS_REGION": "us-east-1",
                "SL8_FLUSH_INTERVAL": f"{self.opts.s2lite_flush_ms}ms", "S2LITE_NO_DASHBOARD": "1",
                "SSL_CERT_FILE": "/bench/s2-ca-certificates.crt"}
        for i, ip in enumerate(ips):
            self.start(i, ["/bench/s2lite-node.sh", str(i)], {**storage, **(lite if i == 0 else {})},
                       entry="/bin/bash", ip=ip)
        direct = build_opener(ProxyHandler({}))
        deadline = time.monotonic() + 120
        while True:
            disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
            try:
                with direct.open(f"http://{ips[0]}:9000/minio/health/cluster", timeout=1) as health:
                    if health.status == 200:
                        break
            except OSError:
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("Silo erasure set never reported write quorum")
            if any(command("docker", "inspect", "-f", "{{.State.Running}}", n) != "true" for n in self.names):
                raise RuntimeError("a Silo node exited during startup")
            time.sleep(.5)
        layout = command("docker", "logs", self.names[0], check=False)
        if "1 set(s), 3 drives per set" not in layout:
            raise RuntimeError("Silo did not form one erasure set of three drives")
        direct.open(s3_bucket_request(f"http://{ips[0]}:9000", S2LITE_BUCKET, "agentbench", self.token),
                    timeout=10).close()
        (self.work / "s2lite-bucket-ready").touch()
        self.readiness["silo"] = {"erasure_set_drives": 3, "storage_class_standard": "EC:1",
                                  "write_quorum": 2, "bucket": S2LITE_BUCKET}
        self.readiness["s2lite"] = {"flush_interval_ms": self.opts.s2lite_flush_ms, "object_store": "Silo (S3 API)"}
        # endpoint 0 is s2-lite; the others are the Silo nodes that hold its data.
        self.nodes = [f"{ips[0]}:8080", f"{ips[1]}:9000", f"{ips[2]}:9000"]

    def provision_precog(self):
        if not self.opts.precog_binary:
            raise RuntimeError("--precog-binary and --precog-revision are required")
        shutil.copy2(self.opts.precog_binary, self.work / "precog-node")
        command(str(self.opts.precog_binary), "init", "--dir", str(self.work), "--nodes", str(self.count),
                "--base-port", str(self.opts.port), "--segment-mb", "64")
        self.token = json.loads((self.work / "cluster.json").read_text())["token"]
        # Each stream is stored on target_copies of the nodes (all of them in a three-node
        # cluster; three of six, by rendezvous hashing, in a six-node one).
        for i in range(self.count):
            path = self.work / f"node-{i}.json"
            cfg = json.loads(path.read_text())
            cfg.update(data_dir=f"/bench/data{i}", target_copies=3, flush_delay_ms=0, dedup_window_ms=None)
            path.write_text(json.dumps(cfg))
            self.config_paths.append(path)
            self.start(i, ["serve", "--config", f"/bench/node-{i}.json"], entry="/bench/precog-node")

    def wait_ready(self):
        deadline = time.monotonic() + 120
        for endpoint in self.nodes:
            self.wait_listener(endpoint, deadline)
        time.sleep(2)
        if self.opts.broker == "nats":
            configs = []
            for i in range(3):
                with urlopen(f"http://127.0.0.1:{self.opts.port+20+i}/jsz", timeout=3) as monitor:
                    config = json.load(monitor)["config"]
                if config.get("sync_always") is not True:
                    raise RuntimeError(f"NATS node {i} does not report JetStream sync_always")
                configs.append(config)
            self.readiness["jetstream"] = configs
        if self.opts.broker == "redpanda":
            settings = {"enable_leader_balancer": "false", "partition_autobalancing_mode": "off"}
            for key, value in settings.items():
                command("docker", "exec", self.names[0], "rpk", "-X",
                        f"admin.hosts=127.0.0.1:{self.opts.port+20}",
                        "cluster", "config", "set", key, value)
            for i in range(3):
                for key, value in settings.items():
                    effective = command("docker", "exec", self.names[i], "rpk", "-X",
                                        f"admin.hosts=127.0.0.1:{self.opts.port+20+i}",
                                        "cluster", "config", "get", key)
                    if effective.strip('"') != value:
                        raise RuntimeError(f"Redpanda node {i} config {key}={effective!r}, expected {value!r}")
            self.readiness["cluster_config"] = settings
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
            command(*args, "namespaces", "set-retention", "--size=-1", "--time=-1",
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
        if self.opts.broker == "postgres":
            query = ("SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming' "
                     "AND sync_state = 'quorum' AND application_name IN ('node1', 'node2')")
            while True:
                streaming = command("docker", "exec", "-e", f"PGPASSWORD={self.token}", self.names[0], "psql",
                                    "-h", "127.0.0.1", "-p", str(self.ports[0]), "-U", "postgres", "-Atc",
                                    query, timeout=10, check=False)
                if streaming == "2":
                    self.readiness["quorum_standbys_streaming"] = 2
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Postgres standbys never reached quorum streaming: {streaming[-2000:]}")
                time.sleep(.5)
        if self.opts.broker in ("redis", "valkey"):
            while True:
                info = command("docker", "exec", self.names[0], f"{self.opts.broker}-cli", "-p",
                               str(self.ports[0]), "INFO", "replication")
                if "connected_slaves:2" in info and info.count("state=online") == 2:
                    self.readiness["online_replicas"] = 2
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError("Redis replicas never synchronized")
                time.sleep(.5)

    def wait_listener(self, endpoint, deadline):
        host, port = endpoint.split(":")
        while True:
            disk_guard(self.work, self.opts.reserve_gib, self.opts.docker_root)
            try:
                with socket.create_connection((host, int(port)), timeout=.25):
                    return
            except OSError:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"broker listener {endpoint} never became ready") from None
                if any(command("docker", "inspect", "-f", "{{.State.Running}}", n) != "true"
                       for n in self.names):
                    raise RuntimeError(f"a broker exited before {endpoint} was ready") from None
                time.sleep(.5)

    def snapshot(self):
        if self.opts.smoke:
            return [smoke_sample(c) for c in self.cgroups]
        samples = []
        for c in self.cgroups:
            cpu = fields(c / "cpu.stat")
            memory = fields(c / "memory.stat")
            samples.append({"cpu_us": cpu["usage_usec"],
                 "cpu_throttled_us": cpu.get("throttled_usec", 0),
                 "anon_mib": memory["anon"] / MIB,
                 "file_mib": memory["file"] / MIB,
                 "charged_mib": int((c / "memory.current").read_text()) / MIB,
                 "peak_mib": int((c / "memory.peak").read_text()) / MIB,
                 "oom_kills": fields(c / "memory.events")["oom_kill"]})
        return samples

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


def s3_bucket_request(endpoint, bucket, access, secret, region="us-east-1"):
    """A SigV4-signed S3 CreateBucket request (no SDK on the runner host)."""
    def sign(key, text):
        return hmac.new(key, text.encode(), hashlib.sha256).digest()
    host = endpoint.split("//", 1)[1]
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    day = stamp[:8]
    empty = hashlib.sha256(b"").hexdigest()
    signed = "host;x-amz-content-sha256;x-amz-date"
    canonical = (f"PUT\n/{bucket}\n\nhost:{host}\nx-amz-content-sha256:{empty}\nx-amz-date:{stamp}\n\n"
                 f"{signed}\n{empty}")
    scope = f"{day}/{region}/s3/aws4_request"
    text = f"AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}"
    key = sign(sign(sign(sign(("AWS4" + secret).encode(), day), region), "s3"), "aws4_request")
    signature = hmac.new(key, text.encode(), hashlib.sha256).hexdigest()
    return Request(f"{endpoint}/{bucket}", method="PUT", headers={
        "x-amz-date": stamp, "x-amz-content-sha256": empty,
        "Authorization": f"AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={signature}"})


def driver_args(opts, nodes):
    args = [str(opts.driver), "-broker", "precog" if is_precog(opts.broker) else opts.broker,
            "-endpoints", ",".join(nodes),
            "-namespace", opts.namespace, "-workers", str(opts.workers), "-seed", str(opts.seed),
            "-timeout", f"{opts.timeout}s"]
    if is_precog(opts.broker):
        args.append(f"-precog-compression={'true' if opts.precog_compression == 'on' else 'false'}")
    if opts.profile in TIMED:
        return args + ["-profile", opts.profile, "-sessions", str(opts.sessions),
                       "-warmup", f"{opts.warmup}s", "-duration", f"{opts.duration}s",
                       "-gap-cap", f"{opts.gap_cap}s", "-burst-window", f"{opts.burst_window_ms}ms",
                       "-linger", f"{opts.linger_ms}ms", "-p99-target", f"{opts.p99_target_ms}ms",
                       "-max-lag", f"{opts.max_lag_ms}ms"]
    args += ["-streams", str(opts.streams), "-rounds", str(opts.rounds)]
    if opts.followers:
        args.extend(("-followers", str(opts.followers)))
    return args


def measure(deployment, opts, nodes):
    args = driver_args(opts, nodes)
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
        if not result or (process.returncode and "verification_error" not in result
                          and "client_error" not in result):
            errors.seek(0)
            raise RuntimeError(f"driver status {process.returncode}: {errors.read().decode(errors='replace')[-4000:]}")
    done = [s for s in samples if s["phase"] == "done"]
    if any(n["oom_kills"] for n in deployment.snapshot()):
        raise RuntimeError("a broker was OOM-killed")
    load = [s for s in samples if s["phase"] == "measure"]
    if not load or not done:
        raise RuntimeError("measurement phase lacks boundary resource samples")
    end = [dict(node) for node in done[0]["nodes"]]
    seconds = result["result"]["seconds"]
    for i, node in enumerate(end):
        node["steady"] = {k: statistics.median(s["nodes"][i][k] for s in load[len(load)//2:])
                          for k in ("anon_mib", "file_mib", "charged_mib")}
        node["cpu_cores_average"] = (done[0]["nodes"][i]["cpu_us"] - load[0]["nodes"][i]["cpu_us"]) / 1e6 / seconds
    if "verification_error" in result:
        result["error"] = result.pop("verification_error")
    if "client_error" in result:
        result["error"] = result.pop("client_error")
    return {**result, "resources": end, "samples": samples, "disk_free_floor_bytes": min_free}


def options():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("broker", choices=IMAGES)
    p.add_argument("--profile", choices=PROFILES, default=EPISODE)
    p.add_argument("--streams", type=int, choices=(100, 1000, 10000, 50000))
    p.add_argument("--rounds", type=int)
    timed = p.add_argument_group("timed profiles (agent-paced-v1, agent-burst-v1, agent-deltas-v1)")
    timed.add_argument("--sessions", type=int, help="concurrently active sessions")
    timed.add_argument("--warmup", type=int, default=60, help="unmeasured seconds before the window")
    timed.add_argument("--duration", type=int, default=300, help="measured seconds")
    timed.add_argument("--gap-cap", type=int, default=900, help="longest gap drawn, seconds")
    timed.add_argument("--burst-window-ms", type=int, default=10)
    timed.add_argument("--linger-ms", type=int, default=0)
    timed.add_argument("--p99-target-ms", type=int, default=50)
    timed.add_argument("--max-lag-ms", type=int, default=5)
    p.add_argument("--namespace", default="bench")
    p.add_argument("--seed", type=int, default=20261128)
    p.add_argument("--workers", type=int, help="appends in flight (default 128, timed profiles 1024)")
    p.add_argument("--followers", type=int, choices=(0, 2), default=0)
    p.add_argument("--driver", type=Path, default=ROOT / "bin/agent-bench")
    p.add_argument("--port", type=int, default=27310)
    p.add_argument("--first-cpu", type=int, default=2)
    p.add_argument("--node-cpus", type=int, choices=(1, 2), default=2,
                   help="CPUs per broker node (a cgroup quota; pinned outside --smoke)")
    p.add_argument("--client-cpus")
    p.add_argument("--smoke", action="store_true",
                   help="unpinned cgroup v1 check that a broker runs; never publishable")
    p.add_argument("--data-root", type=Path, default=Path("/var/tmp"))
    p.add_argument("--reserve-gib", type=int, default=8)
    p.add_argument("--timeout", type=int, default=3600)
    p.add_argument("--precog-binary", type=Path)
    p.add_argument("--precog-revision")
    p.add_argument("--precog-compression", choices=("on", "off"), default="on",
                   help="Precog client batch compression: on is the client default (lz4), off sends raw batches")
    p.add_argument("--s2lite-flush-ms", type=int, default=5,
                   help="SlateDB WAL flush interval for s2-lite (its own local default; 50 for S3 buckets)")
    p.add_argument("--nats-binary", type=Path, default=ROOT / "bin/nats-server")
    p.add_argument("--out", type=Path, required=True)
    opts = p.parse_args()
    if opts.profile in TIMED:
        if opts.sessions is None or not 1 <= opts.sessions <= 1_000_000 or opts.streams or opts.rounds:
            p.error("timed profiles take --sessions (1 to 1,000,000) instead of --streams and --rounds")
        if opts.followers:
            p.error("live subscribers are only defined for agent-episode-v1")
        if opts.warmup < 0 or opts.duration < 1 or opts.gap_cap < 10 or opts.p99_target_ms < 1 or opts.max_lag_ms < 1:
            p.error("timed windows, gap cap, target and lag limit must be positive")
        if opts.timeout < opts.warmup + opts.duration + 60:
            p.error("timeout must cover warm-up, measurement, drain and readback")
        opts.workers = opts.workers or 1024
    else:
        if opts.streams is None or opts.sessions is not None:
            p.error("agent-episode-v1 takes --streams")
        opts.workers = opts.workers or 128
        if opts.rounds is None:
            opts.rounds = max(14, ((100000 + (opts.streams * 14) - 1) // (opts.streams * 14)) * 14)
    if opts.smoke:
        opts.client_cpus = opts.client_cpus or ",".join(map(str, sorted(os.sched_getaffinity(0))))
    else:
        opts.client_cpus = opts.client_cpus or "8-11"
        brokers = set(range(opts.first_cpu, opts.first_cpu + node_count(opts.broker) * opts.node_cpus))
        clients = cpu_set(opts.client_cpus)
        if brokers & clients or not brokers | clients <= os.sched_getaffinity(0):
            p.error("broker and client CPUs must be available and disjoint")
    if is_precog(opts.broker) and (not opts.precog_binary or
                                  not re.fullmatch("[0-9a-f]{40}", opts.precog_revision or "")):
        p.error("Precog needs a binary and its full source revision")
    if opts.broker == "nats":
        if not opts.nats_binary.is_file() or sha256sum(opts.nats_binary) != NATS_BINARY_SHA256:
            p.error("NATS needs the pinned Linux amd64 binary from sh orchestration/fetch-nats.sh")
    if opts.reserve_gib < 1 or (opts.rounds or 0) < 0 or opts.timeout <= 0:
        p.error("reserve, rounds and timeout must be positive")
    if opts.port < 1024 or opts.port > 65493:
        p.error("base port must leave room for broker and replica listeners")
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


def timed_fields(opts):
    if opts.profile not in TIMED:
        return {"streams": opts.streams, "rounds": opts.rounds, "followers": opts.followers}
    return {"sessions": opts.sessions, "warmup_seconds": opts.warmup, "duration_seconds": opts.duration,
            "gap_cap_seconds": opts.gap_cap, "burst_window_ms": opts.burst_window_ms,
            "linger_ms": opts.linger_ms, "p99_target_ms": opts.p99_target_ms, "max_lag_ms": opts.max_lag_ms,
            "followers": 0}


def run(opts):
    opts.docker_root = Path(command("docker", "info", "--format", "{{.DockerRootDir}}"))
    if not opts.docker_root.is_absolute():
        raise RuntimeError("Docker must report a local absolute data directory")
    row = {"schema": 1, "broker": opts.broker, "profile": opts.profile, "seed": opts.seed,
           "namespace": opts.namespace, "workers": opts.workers, "client_cpus": opts.client_cpus,
           **timed_fields(opts),
           "broker_nodes": node_count(opts.broker), "cpus_per_node": opts.node_cpus,
           **({"smoke": {"cpus_per_node": opts.node_cpus, "cpu_pinning": False, "memory_per_node_bytes": SMOKE_BUDGET,
                         "cgroup": "v1", "shared_client_cpus": opts.client_cpus,
                         "nofile": min(65536, resource.getrlimit(resource.RLIMIT_NOFILE)[1]),
                         "host_cpus": os.cpu_count()}} if opts.smoke else {}),
           "precog_revision": opts.precog_revision if is_precog(opts.broker) else None,
           "platform": {k: v for k, v in platform.uname()._asdict().items() if k != "node"},
           "cpu": json.loads(command("lscpu", "-J")),
           "data_filesystem": command("findmnt", "-T", str(opts.data_root), "-n", "-o", "FSTYPE,OPTIONS"),
           "driver_sha256": sha256sum(opts.driver), "runner_sha256": sha256sum(Path(__file__)),
           "host_pressure_start": host_pressure(),
           "disk_free_start_bytes": disk_guard(opts.data_root, opts.reserve_gib, opts.docker_root)}
    if is_precog(opts.broker):
        row["precog_binary_sha256"] = sha256sum(opts.precog_binary)
        row["precog_compression"] = opts.precog_compression
    if opts.broker == "s2lite":
        row["s2lite_flush_ms"] = opts.s2lite_flush_ms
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
            if opts.broker == "robustmq":
                deployment.verify_robustmq_inodes()
            if opts.broker == "rabbitmq":
                deployment.verify_rabbitmq_membership()
        except (OSError, RuntimeError, ValueError, KeyboardInterrupt, subprocess.TimeoutExpired) as exc:
            row["error"] = str(exc) or type(exc).__name__
        finally:
            row["containers"] = deployment.specs
            row["configs"] = deployment.configs()
            row["readiness"] = deployment.readiness
            deployment.cleanup(row)
    row["disk_free_after_cleanup_bytes"] = min(shutil.disk_usage(p).free
                                                for p in (opts.data_root, opts.docker_root))
    row["host_pressure_after_cleanup"] = host_pressure()
    with opts.out.open("x") as out:
        json.dump(row, out, indent=2)
        out.write("\n")
    print(opts.out, row.get("error", row.get("result", {}).get("events_per_second")), flush=True)
    return int("error" in row or "cleanup_errors" in row)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    raise SystemExit(main())
