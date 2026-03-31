#!/usr/bin/env bash
set -euo pipefail

# =========================
# Kafka Topic Init Script
# ODS / DWS / ADS (Industrial Realtime DWH)
# =========================

# 如果 kafka-topics.sh 不在 PATH，请改成绝对路径，例如：

KAFKA_TOPICS="/usr/local/kafka/bin/kafka-topics.sh"


BOOTSTRAP_SERVER="localhost:9092"

# 默认参数（可按机器性能调整）
PARTITIONS=3
REPLICATION_FACTOR=1

# ===== ODS（原始设备事件）=====
ODS_TOPICS=(
  "ods_device_event"
)

# ===== DWS（中间聚合层）=====
DWS_TOPICS=(
  "dws_device_status_10s"
  "dws_production_flow_10s"
)

# ===== ADS（结果层：指标/告警）=====
ADS_TOPICS=(
  "ads_device_metrics_10s"
  "ads_device_topn_10s"
  "ads_production_funnel_10s"
  "ads_device_alert"
)

create_topic() {
  local topic="$1"
  echo "==> Creating topic: ${topic}"

  "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --create \
    --if-not-exists \
    --topic "${topic}" \
    --partitions "${PARTITIONS}" \
    --replication-factor "${REPLICATION_FACTOR}"
}

list_topics() {
  echo
  echo "==> Current topics:"
  "${KAFKA_TOPICS}" --bootstrap-server "${BOOTSTRAP_SERVER}" --list | sort
}

describe_topic() {
  local topic="$1"
  echo
  echo "==> Describe topic: ${topic}"
  "${KAFKA_TOPICS}" \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --describe \
    --topic "${topic}" || true
}

main() {
  echo "Bootstrap server: ${BOOTSTRAP_SERVER}"
  echo "Partitions: ${PARTITIONS}, Replication factor: ${REPLICATION_FACTOR}"
  echo

  for t in "${ODS_TOPICS[@]}"; do
    create_topic "$t"
  done

  for t in "${DWS_TOPICS[@]}"; do
    create_topic "$t"
  done

  for t in "${ADS_TOPICS[@]}"; do
    create_topic "$t"
  done

  list_topics

  # 可选：展示关键 topic 详情
  describe_topic "ods_device_event"
  describe_topic "ads_device_alert"

  echo
  echo "✅ Topic initialization completed."
}

main "$@"
