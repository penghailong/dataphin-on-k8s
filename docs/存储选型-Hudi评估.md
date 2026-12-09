## 文档信息

| 项 | 内容 |
|---|---|
| 更新日期 | 2026-11-18 |
| 适用范围 | 本集群（3 节点 K8S v1.25，MinIO + PG + Iceberg REST 已落地） |
| 上位文档 | 《组件学习教程 · 总纲》 |
| 当前状态 | **评估完成，Hudi 支线挂起**。Iceberg 主线先行，14 篇跑通后再启动 |
| 变更记录 | 2026-11-18 首次成文 |

## 一、结论

**不需要「换」，只需要「加一条并行支线」。**

Iceberg 与 Hudi 是两种互不兼容的表格式，但它们争的是同一块地盘：MinIO 上的目录。完全可以让 `warehouse/` 下同时存在 `iceberg/`（含 `metadata/*.json`）和 `hudi/`（含 `.hoodie/`），两批表共存，Spark 操作 A 表、Trino 查 B 表，互不影响。

因此本次评估的不是「改造成本」，而是「加一条支线要多少工」。结论是：**改动很小**（约 40 行配置 + 1 篇新教程），但**新增一个组件**（Hive Metastore），并有版本矩阵风险。

**最终决定：先完成 Iceberg 主线（教程 05~14），Hudi 作为支线在主线跑通后再启动。**

## 二、为什么不应该「切过去」

切到 Hudi 会伤到现有的三处能力：

1. **Trino 对 Hudi 只读**。Iceberg 那条「Trino 建表 → 写数 → 时间旅行」的完整链路，Hudi 这边只有 Spark 能全做。COW 表支持 snapshot 查询，MOR 表只支持 read_optimized（看不到最新 log）。
2. **Doris 2.1.6 对 Hudi 的支持偏旧**。其 Hudi catalog 覆盖的版本范围有限，且只读。若强行切 Hudi，教程 10 的很多查询演示要降级。
3. **Iceberg 的元数据自包含**。一次 commit 就带上全部元数据；Hudi 必须显式做一次「元数据同步」到 Hive Metastore，链路更长、失败点更多。

Iceberg 在你当前下游（Trino / Kyuubi / Doris / SeaTunnel / DataHub）的契合度更高，保留它作为主线是对的选择。

## 三、改动面积清单

| 教程 | 改动内容 | 量级 |
|---|---|---|
| **04 Iceberg** | **完全不动**，REST Catalog 原样保留，两种表格式并存 | 0 |
| **01 MinIO** | 不动，只多一个 `warehouse/hudi/` 目录 | 0 |
| **03 Kafka / 11 DS / 13 APISIX / 14 监控** | 不动 | 0 |
| **02 PostgreSQL** | 加一个库 `metastore` + 一个用户（供 HMS 使用，复用现有 PG 实例） | ~6 行 |
| **00 集群基线** | 命名空间清单加 `hivemetastore`（或并入 iceberg 命名空间） | ~2 行 |
| **07 Spark** | 镜像加 `hudi-spark3.5-bundle_2.12`；sparkConf 加 3 条：HoodieCatalog、HoodieSparkSessionExtension、KryoRegistrar | ~12 行 |
| **08 Trino** | values 加一段 `hudi` catalog：`connector.name=hudi` + `hive.metastore.uri` + `fs.native-s3` | ~12 行 |
| **09 Kyuubi** | 同 07，加 3 条 spark conf | ~6 行 |
| **10 Doris** | `CREATE CATALOG hudi PROPERTIES(...)` | ~15 行 |
| **05 SeaTunnel / 06 Flink / 12 DataHub** | 可选。Hudi sink 与 flink-hudi connector 版本挑剔，初期不做 | 可选 |

**必改合计：约 40 行配置 + 1 篇新教程（编号暂定 04b：Hudi 表格式）。**

所有改动都是在现有文件里**追加一段**，没有一处需要推倒重写。这是「并存」相比「切换」的最大优势。

## 四、真正的成本在三个地方

### 4.1 Hive Metastore 是绕不过去的硬依赖

这是最关键的一点。Iceberg 有 REST Catalog（一个 HTTP 服务，自己就能写客户端），而 Hudi **没有对应物**，只有 Hive Metastore（Thrift 9083）或 JDBC 模式。

Trino 的 hudi connector 官方要求写得很明确：

```properties
connector.name=hudi
hive.metastore.uri=thrift://example.net:9083
```

也就是说：**「学 Hudi」实质是「学 Hudi + 部署 HMS」**。

- 好消息：HMS 可以复用教程 02 的 PostgreSQL 实例做元数据库，不必另装 MySQL。
- 坏消息：HMS 约占 1 GiB 内存，需要重新核算 3 个 worker（各 9.58 GiB）还能装下多少组件。

### 4.2 版本矩阵是人质，不要一上手就上 Hudi 1.x

栈已固定：Spark 3.5.1、Doris 2.1.6、Trino（chart 版）。Hudi 可选的交集如下：

| Hudi 版本 | 表格式版本 | 判断 |
|---|---|---|
| **0.15.0（推荐）** | 6 | Spark 3.5 默认构建；Trino 0.12.3+ 全兼容；Doris 2.1 的 hudi catalog 在覆盖范围内 |
| 1.0 / 1.2 | 8 / 9 | Trino 与 Doris 2.1 对表格式 8 的读取有门槛，容易出现「Spark 写得进、Trino 读不出」 |

**学习环境取 0.15.0**。1.x 的新特性（`hoodie.*` 配置前缀、记录级索引）等 0.15 跑通后再评估升级。

### 4.3 两个一定会踩的坑

**坑一：Hudi 走 Hadoop S3A，不走 Iceberg 的 S3FileIO。**

```
fs.s3a.path.style.access=true
fs.s3a.endpoint=http://minio.minio.svc.cluster.local:9000
```

`path-style` 这个坑会以另一种形态再出现一次（教程 04 里那个 `CATALOG_S3_PATH__STYLE__ACCESS` 双下划线是同一类问题）。提前记住，能省半小时。

**坑二：Hudi 表不会自动出现在 HMS。**

写入时必须显式带：

```
hoodie.datasource.hive_sync.enable=true
hoodie.datasource.hive_sync.mode=hms
hoodie.datasource.hive_sync.metastore.uris=thrift://hive-metastore:9083
```

否则 Spark 写得进去，Trino 查不到。

## 五、三条路线对比

| 路线 | 做法 | 代价 | 结论 |
|---|---|---|---|
| **A. 并存** | Iceberg 当主线，新增 04b 教 Hudi，共用一套 HMS | 1 篇新教程 + 40 行配置 + HMS 1 GiB | **采纳**。两种格式都能学，现有链路零风险 |
| B. 全切 Hudi | 04 重写，05/07/08/09 全部换语义 | 大改；Trino 失去写能力，Doris 版本受限 | 否决 |
| C. 只在 Spark 侧学 | 不装 HMS，按路径读写 `s3a://warehouse/hudi/...` | 0 新增组件，约 1 小时 | 可作为 04b 的第一步：先看清格式长什么样 |

**执行方式**：04b 内部按 C → A 两步走。第一步只用 Spark 按路径读写，确认 `.hoodie` 目录结构与 COW/MOR 差异；第二步再上 HMS，让 Trino / Kyuubi / Doris 都能查。

## 六、后续计划与启动条件

### 6.1 时间点

**主线优先，Hudi 挂起。**

1. 现在：把教程 06（Flink）~ 14（监控）逐个跑通，Iceberg 的写入 / 查询链路在 05（SeaTunnel 批）、06（Flink CDC）、07（Spark）、08（Trino）、09（Kyuubi）中陆续验证。
2. 主线 14 篇全部验收通过后，再回头在 04 后面插入 04b。
3. 到那时 HMS 顺带成为「元数据中心」的学习素材——把 HMS 与 Iceberg REST Catalog 摆在一起讲，正好回答「为什么 Iceberg 敢不要 HMS、Hudi 为什么不敢」。

### 6.2 启动 Hudi 支线的前置检查单

- [ ] 主线 14 篇验收完毕，无遗留故障
- [ ] 集群剩余内存 ≥ 4 GiB（HMS 约 1 GiB + 余量）
- [ ] 04 的 Iceberg 建表与 Spark/Trino 读写均已实测通过
- [ ] Harbor 已备好镜像：HMS、Hudi bundle jar
- [ ] 确认 Hudi 版本取 0.15.0，且 Spark 3.5.1 / Doris 2.1.6 兼容性实测通过

### 6.3 额外收益（可选进阶）

若上了 HMS，Iceberg 也可以再加一个 HiveCatalog 指向同一个 HMS，形成「一个元数据中心管理多种表格式」的形态——这是生产上更常见的架构。此项留作进阶内容，不进主线。

## 七、一页速记

- 换格式 = 伪命题，**并存**才是答案
- 改动量：**40 行配置 + 1 篇教程**，零重写
- 唯一新组件：**Hive Metastore**（约 1 GiB，可复用现有 PG）
- 版本选 **Hudi 0.15.0**，不要一上手就 1.x
- 两个必踩坑：**S3A path-style**、**meta sync 不自动**
- 时间点：**Iceberg 主线跑完再说**
