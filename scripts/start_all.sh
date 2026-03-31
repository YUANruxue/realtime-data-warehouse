#!/usr/bin/env bash
set -euo pipefail

KAFKA_HOME="/usr/local/kafka"
FLINK_HOME="/usr/local/flink"

echo "==> Starting ZooKeeper..."
"${KAFKA_HOME}/bin/zookeeper-server-start.sh" -daemon "${KAFKA_HOME}/config/zookeeper.properties"

sleep 3

echo "==> Starting Kafka..."
"${KAFKA_HOME}/bin/kafka-server-start.sh" -daemon "${KAFKA_HOME}/config/server.properties"

sleep 3

echo "==> Starting Flink cluster..."
"${FLINK_HOME}/bin/start-cluster.sh"

sleep 3

echo "==> Current Java processes:"
jps

echo "✅ Kafka + ZooKeeper + Flink started."
