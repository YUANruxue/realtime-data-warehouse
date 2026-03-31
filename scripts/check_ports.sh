Kafka: 9092
ZooKeeper: 2181
Flink Web UI: 8081
#!/usr/bin/env bash
set -euo pipefail

echo "==> Checking service ports..."

for port in 2181 9092 8081; do
  if ss -lntp | grep -q ":${port} "; then
    echo "PORT ${port}: LISTENING"
    ss -lntp | grep ":${port} "
  else
    echo "PORT ${port}: NOT LISTENING"
  fi
  echo "----------------------------------------"
done

echo "✅ Port check finished."
