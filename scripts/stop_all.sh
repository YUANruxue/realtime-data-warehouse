#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="/usr/local/kafka"
FLINK_HOME="/usr/local/flink"

echo "==> Stopping Flink cluster..."
"${FLINK_HOME}/bin/stop-cluster.sh" || true

sleep 2

echo "==> Stopping Kafka..."
"${KAFKA_HOME}/bin/kafka-server-stop.sh" || true

sleep 2

echo "==> Stopping ZooKeeper..."
"${KAFKA_HOME}/bin/zookeeper-server-stop.sh" || true

sleep 2

echo "==> Remaining Java processes:"
jps

echo "✅ Kafka + ZooKeeper + Flink stopped."
