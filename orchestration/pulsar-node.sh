#!/usr/bin/env bash
set -euo pipefail
node=$1
data=/bench/data$node
export PULSAR_LOG_DIR=$data/logs
mkdir -p "$PULSAR_LOG_DIR"

PULSAR_MEM="-Xms128m -Xmx256m -XX:MaxDirectMemorySize=128m" \
  PULSAR_ZK_CONF="/bench/node$node.zookeeper" bin/pulsar zookeeper &
zk=$!
while [[ ! -e /bench/pulsar-metadata-ready ]]; do
  kill -0 "$zk"
  sleep .25
done
PULSAR_MEM="-Xms128m -Xmx768m -XX:MaxDirectMemorySize=1536m" \
  PULSAR_BOOKKEEPER_CONF="/bench/node$node.bookie" bin/pulsar bookie &
PULSAR_MEM="-Xms128m -Xmx1024m -XX:MaxDirectMemorySize=1536m" \
  PULSAR_BROKER_CONF="/bench/node$node.broker" bin/pulsar broker &
# Exiting the container on the first unexpected service exit also stops the survivors.
wait -n
