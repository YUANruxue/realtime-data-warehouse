# Realtime Data Warehouse (Kafka + Flink)

基于 **Kafka + Flink SQL** 的实时数仓项目，模拟设备状态事件流，完成数据采集、实时计算、分层建模、核心指标输出与异常告警，支持设备状态监控与生产流程分析。

> 项目在单机 VM 环境下开发与验证，受本地资源限制，ODS / DWS / ADS / Alert 各层任务采用 **分步运行方式** 完成功能验证。

---

## 1. 项目背景

在工业生产场景中，设备会持续产生状态数据（如启动、运行、暂停、完成、故障等）。  
如果缺少实时计算与监控能力，状态波动和异常问题往往难以及时发现，影响生产效率与故障响应速度。

本项目从通用实时数仓架构出发，结合设备状态监控场景进行语义映射，实现：

- 设备状态数据实时接入
- 实时窗口聚合与分层建模
- 核心监控指标输出
- 异常检测与告警输出

---

## 2. 技术栈

- **消息队列：** Kafka
- **流式计算：** Flink SQL
- **数据模拟：** Python
- **运行环境：** Linux / 单机 VM
- **异常检测：** 阈值规则（温度 / 压力）

---

## 3. 项目架构

```text
Python Producer
    ↓
Kafka (ods_device_event)
    ↓
Flink SQL Source
    ↓
DWS (dws_device_status_10s)
    ↓
ADS (ads_device_metrics_10s)
    ↓
Alert (ads_device_alert)
```

------

## 4. 已实现内容

### 4.1 数据采集层

- 使用 Python Producer 模拟 **10 台设备**状态事件流
- 完成 ODS / DWS / ADS / Alert 共 **4 类 Topic** 规划与初始化
- 支持 Kafka Console 验证原始事件流输出

### 4.2 Flink Source

- 基于 Kafka 创建 Source 表
- 配置 Event Time 与 Watermark
- 支持 JSON 事件解析与乱序处理

### 4.3 DWS 层

已实现：

- `dws_device_status_10s`
- 按 **10s 窗口**聚合设备状态事件
- 输出事件数、活跃设备数等中间聚合指标

### 4.4 ADS 层

已实现：

- `ads_device_metrics_10s`
- 输出活跃设备数、运行事件数、故障事件数、启动事件数、完成事件数、故障率等核心监控指标

### 4.5 Alert 告警分支

已实现：

- `ads_device_alert`
- 基于温度/压力阈值规则识别设备异常
- 输出告警事件到 Kafka Alert Topic

------

## 5. 项目目录结构

```
realtime-data-warehouse/
├── README.md
├── .gitignore
├── requirements.txt
├── docs/
│   ├── ods_device_event_consumer.png
│   ├── dws_device_status_output.png
│   ├── ads_device_metrics_output.png
│   └── ads_device_alert_output.png
├── scripts/
│   └── init_topics.sh
├── producer/
│   └── device_event_producer.py
└── flink_sql/
    ├── source_kafka.sql
    ├── dws_device_status.sql
    ├── ads_production_metrics.sql
    └── ads_device_alert.sql
```

------

## 6. 快速运行

### 6.1 初始化 Kafka Topics

```
bash scripts/init_topics.sh
```

### 6.2 启动 Producer

```
python producer/device_event_producer.py
```

### 6.3 启动 Flink SQL Client

```
/usr/local/flink/bin/sql-client.sh
```

### 6.4 依次执行 SQL

- `flink_sql/source_kafka.sql`
- `flink_sql/dws_device_status.sql`
- `flink_sql/ads_production_metrics.sql`
- `flink_sql/ads_device_alert.sql`

> 说明：由于单机 VM 资源有限，DWS / ADS / Alert 建议采用**分步提交、分步验证**方式运行。

------

## 7. 结果验证

通过 Kafka Console Consumer 分别验证以下输出：

- `ods_device_event`
- `dws_device_status_10s`
- `ads_device_metrics_10s`
- `ads_device_alert`

建议在 `docs/` 目录下补充运行截图。

------

## 8. 项目亮点

- 实现了 **Kafka → Flink → ODS / DWS / ADS / Alert** 的完整实时链路
- 具备 **Event Time / Watermark / TUMBLE Window / Checkpoint** 实战经验
- 输出设备监控核心指标，支持活跃设备、故障事件与故障率分析
- 基于规则实现异常告警输出，具备向实时监控系统扩展的基础能力
- 能够将通用实时数仓能力迁移到设备状态监控场景

------

## 9. 已知限制

- 当前项目运行环境为单机 VM，Flink 可用资源有限
- DWS / ADS / Alert 任务主要采用**分步运行方式**完成验证
- 当前异常检测采用阈值规则，后续可扩展为统计型/时间序列型异常检测

------

## 10. 后续优化方向

- 增加窗口波动异常检测（如 max-min / 统计规则）
- 增加 TopN 与流程转化分析模块
- 对接 ClickHouse 查询层
- 增加 BI 实时监控看板
- 增加 Docker 化部署说明

------

## 11. 说明

本项目主要用于学习与求职展示，重点体现：

- 实时数据链路搭建能力
- 实时数仓分层建模思路
- 从监控指标输出到异常告警的完整实践能力
