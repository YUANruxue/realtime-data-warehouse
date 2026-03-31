import json
import random
import time
from datetime import datetime, timezone
from typing import Dict, List

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = ["localhost:9092"]
TOPIC = "ods_device_event"

# 你可以先用 5~10 台设备
DEVICE_IDS: List[str] = [f"D{1000 + i}" for i in range(1, 11)]

# 设备状态流（可以理解为“生产流程状态”）
EVENT_TYPES = ["STARTUP", "RUNNING", "PAUSE", "COMPLETE", "FAULT"]

# 每种事件的基础参数范围（用于模拟更真实的数据）
BASE_RANGES = {
    "STARTUP": {"temperature": (35, 55), "pressure": (0.8, 1.2), "rpm": (500, 1500)},
    "RUNNING": {"temperature": (60, 88), "pressure": (1.0, 1.7), "rpm": (1800, 4200)},
    "PAUSE": {"temperature": (40, 65), "pressure": (0.7, 1.1), "rpm": (0, 300)},
    "COMPLETE": {"temperature": (45, 70), "pressure": (0.8, 1.2), "rpm": (0, 800)},
    "FAULT": {"temperature": (85, 110), "pressure": (1.6, 2.4), "rpm": (3000, 5500)},
}

# 每种状态出现概率（总和约等于1）
EVENT_WEIGHTS = [0.10, 0.62, 0.08, 0.15, 0.05]


def now_ts_ms() -> int:
    return int(time.time() * 1000)


def iso_time() -> str:
    # UTC ISO 格式（你也可以改成本地时间）
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def rand_in_range(low: float, high: float, ndigits: int = 2) -> float:
    return round(random.uniform(low, high), ndigits)


def choose_event_type() -> str:
    return random.choices(EVENT_TYPES, weights=EVENT_WEIGHTS, k=1)[0]


def build_device_event(device_id: str) -> Dict:
    event_type = choose_event_type()
    base = BASE_RANGES[event_type]

    temperature = rand_in_range(*base["temperature"])
    pressure = rand_in_range(*base["pressure"])
    rpm = int(rand_in_range(*base["rpm"], ndigits=0))

    # 给 RUNNING 事件偶尔制造一点异常值（方便你测试告警）
    # 比如温度偶发超阈值 > 90，压力偶发超阈值 > 1.8
    if event_type == "RUNNING" and random.random() < 0.08:
        temperature = round(random.uniform(90, 102), 2)  # TEMP_HIGH
    if event_type == "RUNNING" and random.random() < 0.05:
        pressure = round(random.uniform(1.85, 2.2), 2)  # PRESSURE_HIGH

    # 生产线/车间信息（可选，后续做维度分析）
    line_id = random.choice(["L1", "L2", "L3"])
    workshop_id = random.choice(["W_A", "W_B"])

    event = {
        "event_id": f"{device_id}-{now_ts_ms()}-{random.randint(1000, 9999)}",
        "device_id": device_id,
        "line_id": line_id,
        "workshop_id": workshop_id,
        "event_type": event_type,             # STARTUP / RUNNING / PAUSE / COMPLETE / FAULT
        "temperature": temperature,           # 温度（℃）
        "pressure": pressure,                 # 压力（bar/MPa，按你定义）
        "rpm": rpm,                           # 转速
        "status_code": 0 if event_type != "FAULT" else 1,
        "event_time": iso_time(),             # 事件时间（建议给 Flink 做 event time）
        "ts_ms": now_ts_ms()                  # 毫秒时间戳（可选）
    }
    return event


def create_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        retries=3,
        acks="all",
        linger_ms=10,
        # batch_size 可按需加
    )


def main():
    producer = create_producer()
    print(f"Producing to topic={TOPIC}, brokers={BOOTSTRAP_SERVERS}")

    try:
        while True:
            # 每轮给多个设备发一批事件，模拟并发设备状态流
            for device_id in DEVICE_IDS:
                event = build_device_event(device_id)
                producer.send(TOPIC, value=event)

            producer.flush()

            # 控制发送频率（你可以调小一点让数据更快）
            time.sleep(1)

    except KeyboardInterrupt:
        print("Stopped by user.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
