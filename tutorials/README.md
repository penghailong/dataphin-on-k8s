# 组件教程索引

本目录共 15 篇分册，按"依赖顺序"编排。每篇结构统一：**定位 → 核心概念 → 部署步骤 → 验证 → 踩坑附录**。建议按 00 → 14 顺序读，也可按需跳读。

| 序号 | 教程 | 组件 | 核心产出 | 前置依赖 |
|---|---|---|---|---|
| 00 | [集群底座](00-cluster-baseline.md) | local-path / metrics-server / Harbor | StorageClass、监控指标、镜像仓库 | 无 |
| 01 | [MinIO](01-minio.md) | MinIO | S3 对象存储 `warehouse` 桶 | 00 |
| 02 | [PostgreSQL](02-postgresql.md) | PostgreSQL 15.6 | 各组件元数据库 | 00 |
| 03 | [Kafka](03-kafka.md) | Strimzi / Kafka | KRaft 消息队列（可选，已拆除） | 00 |
| 04 | [Iceberg REST](04-iceberg.md) | tabulario/iceberg-rest | 表格式 Catalog | 01、02 |
| 05 | [SeaTunnel](05-seatunnel.md) | SeaTunnel 2.3.8 | 批量入湖 | 01、02、04 |
| 06 | [Flink](06-flink.md) | Flink Operator 1.9.0 | 流计算（可选旁路） | 00 |
| 07 | [Spark](07-spark.md) | Spark Operator 2.5.2 | 批处理作业 | 01、02、04 |
| 08 | [Trino](08-trino.md) | Trino 435 | SQL 查询、跨源联邦 | 01、02、04 |
| 09 | [Kyuubi](09-kyuubi.md) | Kyuubi 1.9.2 | JDBC/REST 查询服务 | 07、08 |
| 10 | [Doris](10-doris.md) | Doris operator 24.2.0 | OLAP 引擎 | 00 |
| 11 | [DolphinScheduler](11-dolphinscheduler.md) | DolphinScheduler 3.2.1 | 调度 | 08 |
| 12 | [DataHub](12-datahub.md) | DataHub v1.9.0 | 元数据与血缘 | 08 |
| 13 | [APISIX](13-apisix.md) | APISIX 3.8.0 | 数据 API 网关 | 08 |
| 14 | [Prometheus + Grafana](14-prometheus-grafana.md) | kube-prometheus-stack 48.3.3 | 监控告警 | 00 |

## 阅读提示

- **只想跑通数仓主链路**：00 → 01 → 02 → 04 → 05 → 08 → 11 → 12 即可。
- **01/02/04/05 是硬依赖链**：Iceberg 要 PG 做 catalog，SeaTunnel 要有 MinIO + Iceberg。
- **每篇末尾都有"附录：踩坑记录"**，遇到报错先去那里找——90% 的坑都记在里面了。

## 与主文档的关系

主文档 [README.md](../README.md) 负责讲"整体怎么连起来"和"跨组件的避坑知识库"；本目录负责每个组件的**逐步骤可执行细节**。两者配合读效率最高。
