# 基于 K8S 搭建类 Dataphin 数据中台（V2.0 实测落地版）

<p align="center">
  <b>3 台虚拟机 · 13 个开源组件 · 一条真跑通的湖仓链路</b><br>
  采集 → ODS → DWD → DWS → ADS → 血缘 → 调度 → 监控，每一步都有实测数据与踩坑根因
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Kubernetes-v1.25.0-326CE5?logo=kubernetes&amp;logoColor=white" alt="Kubernetes">
  <img src="https://img.shields.io/badge/Iceberg-1.6.0-1a6ba5" alt="Iceberg">
  <img src="https://img.shields.io/badge/Trino-435-dd00a4" alt="Trino">
  <img src="https://img.shields.io/badge/DataHub-v1.9.0-1890ff" alt="DataHub">
  <img src="https://img.shields.io/badge/Docs-15%20篇分册-2ea44f" alt="Docs">
  <img src="https://img.shields.io/badge/License-MIT-blue" alt="License">
</p>

![架构总览](assets/architecture.svg)

<p align="center"><sub>▲ 六层架构 + 三节点部署拓扑，完整版见 <a href="#二整体架构设计">第二章</a>，另有 <a href="assets/data-pipeline.svg">数据链路图</a> 与 <a href="assets/deployment-topology.svg">部署拓扑图</a></sub></p>

---

## 目录

- [一、这个项目是什么](#一这个项目是什么)
- [二、整体架构设计](#二整体架构设计)
- [三、选型思路与技术栈取舍](#三选型思路与技术栈取舍)
- [四、K8s 集群：三台虚拟机从裸机到 Ready](#四k8s-集群三台虚拟机从裸机到-ready)
- [五、组件清单与版本矩阵](#五组件清单与版本矩阵)
- [六、部署路线总览](#六部署路线总览)
- [七、从零开始：底座与环境](#七从零开始底座与环境)
- [八、组件部署要点（按教程索引）](#八组件部署要点按教程索引)
- [九、数仓分层与建模：一条真实的数据链路](#九数仓分层与建模一条真实的数据链路)
  - [专题：电商数仓四层建模设计（ODS / DWD / DWS / ADS）](docs/电商数仓四层建模设计.md)
- [十、调度落地：DolphinScheduler 纯 SQL 工作流](#十调度落地dolphinscheduler-纯-sql-工作流)
- [十一、元数据与血缘：DataHub 全链路溯源](#十一元数据与血缘datahub-全链路溯源)
- [十二、避坑知识库（核心沉淀）](#十二避坑知识库核心沉淀)
- [十三、运维手册](#十三运维手册)
- [十四、后续迭代方向：从学习环境走向生产基线](#十四后续迭代方向从学习环境走向生产基线)
- [附录](#附录)

---

## 一、这个项目是什么

DataPhin（阿里数据中台产品）把"数据引入 → 规范建模 → 数据开发 → 调度运维 → 数据服务 → 资产治理"串成一条流水线。本项目用**开源组件**在 K8S 上复刻这条流水线的核心骨架，目标是回答三个问题：

1. **一套数据中台的数据是怎么从业务库流到分析表的？**（采集 → ODS → DWD → DWS → ADS）
2. **每一层的表、字段、任务之间的血缘关系怎么自动沉淀下来？**（DataHub）
3. **这条链路怎么被周期调度、可观测、可复现？**（DolphinScheduler + Prometheus）

本项目不是"架构规划 PPT"，而是**逐组件实跑验证**的工程记录：每个组件都给出了在真实集群上的安装命令、验证方法，以及**踩过的坑与根因**。所有数据（表行数、血缘条数、内存占用）均来自实测。

> **阅读约定**：本文默认读者已有一个可用的 K8S 集群（1 master + 2 worker 即可）。组件详细安装步骤见 [`tutorials/`](tutorials/) 目录下 15 篇分册，本文负责讲清"整体怎么连起来"与"哪里会翻车"。

### 与 DataPhin 的能力对照

| 能力域 | DataPhin 能力 | 本项目开源实现 | 状态 |
|---|---|---|---|
| 数据集成 | 批量/实时接入 | SeaTunnel（BATCH 全量入湖） | 已跑通 |
| 存储底座 | 湖仓一体、ACID | MinIO + Iceberg REST Catalog | 已跑通 |
| 计算 | 批 / 交互查询 | Trino（SQL）、Spark Operator（批） | 已跑通 |
| 调度 | 依赖编排、周期调度 | DolphinScheduler 3.2.1 | 已跑通 |
| 治理 | 元数据、血缘 | DataHub v1.9.0 | 已跑通 |
| 服务 | 数据 API | APISIX 网关 + Kyuubi | 已验证（当前停机省资源） |
| 实时 | Flink CDC 流式入湖 | Flink Operator | 已验证，未接入主链路 |

### 适合谁看

| 👍 值得看，如果你是 | 👋 可以先收藏，如果你想要 |
|---|---|
| 后端 / 数据开发，想把"数据中台"从名词变成能跑的东西 | 一套开箱即用、生产可上线的商业级平台（本项目的定位是**学习环境的最小闭环**） |
| 手上只有 1~3 台机器，却要装 10+ 个大数据组件 | 现成的托管服务（这套东西的价值在于**知道每个组件为什么这么配**） |
| 正在被 `ImagePullBackOff` / `OOMKilled` / PVC 绑死节点折磨 | 只要一份架构 PPT（这里全是实测数据和踩坑根因） |
| 需要给团队讲清"ODS/DWD/DWS/ADS 到底怎么落表、血缘怎么自动出" | 云原生平台开发（不涉及 operator 二次开发） |

**硬件门槛**：3 台 8 vCPU 虚拟机，内存合计约 **26.7 GiB**（3.7 + 11.5 + 11.5），磁盘每台 100 G。低于这个配置跑不全，但"最小链路"（第 1.3 节的路径 A）压到 2 台 8 G 也能跑。

### 三种读法（按你的时间选一条）

| 路径 | 适合 | 顺序 | 耗时 |
|---|---|---|---|
| **A. 只想看效果** | 评估要不要用这套方案 | 本文第九、十一章（数仓四层 + 血缘截图）→ [`docs/电商数仓四层建模设计.md`](docs/电商数仓四层建模设计.md) | 20 分钟 |
| **B. 想复现主链路** | 手上已有 K8S，想跑通"入湖 → 建模 → 血缘" | `tutorials/` 00 → 01 → 02 → 04 → 05 → 08 → 11 → 12，再回本文第九、十章 | 1~2 天 |
| **C. 想全量搭一遍** | 从裸机开始，13 个组件全上 | 本文第四、五、六章 → `tutorials/` 00~14 顺序读 → 第十三章运维 | 3~5 天 |

> 时间估算基于"边看边敲、遇错查第十二章"的节奏；组件镜像提前同步到本地 Harbor 能省掉一半时间。

---

## 二、整体架构设计

架构不是把组件摞在一起，而是在**给定约束下做取舍**。所以这一章先讲约束，再讲分层，最后讲数据怎么流、Pod 落在哪台机器上。第三章再把每个位置的"为什么是它、为什么不是别人"逐条摊开。

### 2.1 三个硬约束

这套架构不是"设计"出来的，是被三个约束**逼**出来的。后面所有选型结论，追根溯源都能回到这张表：

| 约束 | 具体表现 | 对架构的直接影响 |
|---|---|---|
| **内存极小** | master 可分配 3.58 GiB，node1/node2 各 11.46 GiB；kubelet + Calico + CoreDNS 已吃掉一部分 | 所有组件单副本、无 HA；JVM 堆必须显式写死；DataHub 与 Trino 必须分居两节点；组件用完可 `scale 0` 停掉 |
| **出网被封** | `registry-1.docker.io` 被 DNS 污染到境外错误 IP，改 hosts、换 DoH 均无效 | 自建 Harbor（独立宿主机 132），全部镜像先落内网，集群只认 `harbor:443/...` |
| **只有本地盘** | `local-path` provisioner，PV 用 nodeAffinity 绑死节点 | 有状态组件不可漂移：节点挂了数据不是丢失而是**不可达**；升级必须先确认 PV 所在节点 |

> **如果换环境会怎样**：把这份文档搬到 3 台 32C/128G + Ceph 的机器上，"单副本、分批启停、nodeSelector 固化"这些结论全部要改（3.11 节列了改造点）。但它们成立的原因很具体，不是拍脑袋。

### 2.2 分层架构

对照文首的架构总览图：从上到下六层，**数据自下而上流动，治理与可观测性纵向贯穿**。

| 层 | 职责 | 本项目组件 | 对应 Dataphin 能力域 | 为什么单独成层 |
|---|---|---|---|---|
| ① 数据源 | 业务系统落地库 | PostgreSQL 15.6 | 数据引入 | 源端只读，不承担任何计算，保证业务库不被分析负载打挂 |
| ② 数据集成 | 把数据搬进湖 | SeaTunnel 2.3.8、Trino CTAS、Flink CDC（旁路） | 数据集成 | 搬数与建模解耦：换一个源端只改集成层，不动下游 |
| ③ 湖仓存储 | 存表、存元数据 | MinIO + Iceberg REST 1.6.0 + PG catalog | 数据建模（存储底座） | 计算引擎无状态，**知识全在 catalog**；换个引擎不用搬数据 |
| ④ 计算引擎 | 执行 SQL / 作业 | Trino 435、Spark 3.5.1、Kyuubi 1.9.2 | 数据开发 | 同一份 Iceberg 表可被三种引擎读，按场景选引擎而不是选存储 |
| ⑤ 调度编排 | 决定"什么时候跑、按什么顺序跑" | DolphinScheduler 3.2.1 | 调度运维 | 调度与执行分离：SQL 谁跑都行，DS 只管顺序与重试 |
| ⑥ 数据服务 | 把结果给出去 | APISIX 3.8、JDBC/REST 客户端 | 数据服务 | 出口收敛，鉴权与限流才有地方做 |
| 纵向 · 治理 | 元数据、血缘、影响分析 | DataHub v1.9.0 | 资产治理 | 它必须横切所有层——血缘断在任何一层，追溯就失效 |
| 纵向 · 可观测 | 指标、看板、告警 | Prometheus + Grafana（kps 48.3.3） | 运维监控 | 同上，内存是最大风险源，必须全局可见 |
| 底座 | 容器编排与运行时 | Kubernetes v1.25.0 + containerd + Calico + local-path + Harbor | — | 一份 YAML 复现整套环境 |

三个设计上的取舍值得说明：

1. **没有独立的"元数据中心"层**。Iceberg 的 catalog 就承担了表元数据，DataHub 承担的是**跨系统**的技术元数据与血缘。两者不重复：catalog 回答"这张表长什么样"，DataHub 回答"这张表从哪来、影响谁"。
2. **Kyuubi 放在计算层而不是服务层**。它的本质是"把 Spark 变成一个常驻的 JDBC 服务"，是计算引擎的另一种接入形态；服务层的职责是 API 治理，不该混。
3. **Flink CDC 画成旁路而不是主线**。它有完整的部署验证（教程 06），但没有接入主链路——原因是真实的，见 3.5 节。

### 2.3 数据链路：一次跑数经过谁

![数据流转](assets/data-pipeline.svg)

一条数据从业务库走到 ADS，中间 4 次搬运、外加 1 条观察链路，每跳都有明确的产物与失败影响：

| 跳 | 从 → 到 | 谁在干 | 产物 | 这跳挂了会怎样 |
|---|---|---|---|---|
| 1 | `platform.ecommerce.src_*` → `iceberg.ods.*` | SeaTunnel BATCH | 5 张贴源镜像表 | 下游全断，但源库不受影响，可重跑 |
| 2 | `iceberg.ods.*` → `iceberg.dwd.dwd_order_detail` | Trino CTAS（JOIN 5 表） | 24 列明细宽表 | DWS/ADS 全断 |
| 3 | `dwd` → `iceberg.dws.*`（3 张） | Trino CTAS（GROUP BY） | 客户 / 区域 / 品牌三张汇总 | ADS 断 |
| 4 | `dws` → `iceberg.ads.*`（4 张） | Trino CTAS | 面向应用的指标结果 | 报表空窗 |
| 5 | 全链路 | DataHub 采集 | 表级 + 列级血缘 | 不影响跑数，但**出问题查不动** |

**关键设计**：第 1 跳用 SeaTunnel（因为要跨异构系统、要连接池管理），第 2~4 跳全部用 Trino CTAS（因为已经在同一个 catalog 里，再起一个作业框架是浪费）。这条"混合"路线是实测出来的最优解，不是教条。

### 2.4 部署拓扑：Pod 到底落在哪

![部署拓扑](assets/deployment-topology.svg)

| 节点 | 角色 | 承载 | 内存水位 |
|---|---|---|---|
| master1 `192.168.40.180` | control-plane | kube-apiserver / etcd / scheduler / controller-manager + coredns | 64%（3.58 GiB 可分配，不跑业务） |
| node1 `192.168.40.181` | worker | DataHub 6 组件、iceberg-rest、kyuubi、prometheus/grafana/alertmanager、ingress-nginx | 67% |
| node2 `192.168.40.182` | worker | Trino coordinator + worker、PostgreSQL、MinIO、DolphinScheduler、metrics-server、coreDNS、local-path | 48% |

两条落点规则必须记住，否则重启就出事：

```bash
# 规则一：有状态组件与 PV 同节点（local-path 的 PV 绑死节点）
kubectl -n datahub get sts prerequisites-mysql -o jsonpath='{.spec.template.spec.nodeSelector}'

# 规则二：DataHub 与 Trino 不能同节点（实测同处 node1 直接 OOM）
kubectl -n trino patch deploy trino-worker --type=merge \
  -p '{"spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"xianchaonode2"}}}}}'
```

> 改 STS 的 `nodeSelector` 后，**Pending 的旧 Pod 不会自动重建**，必须 `kubectl delete pod` 触发——这个坑在 12.6 节。

### 2.5 六条设计原则（都是踩坑换来的）

1. **一组件一命名空间**：`kubectl get pods -n trino` 只看一个组件；删组件 `kubectl delete ns xxx` 一条命令干净。
2. **跨命名空间必须写全限定域名**：`pg-postgresql.postgresql.svc.cluster.local:5432`。少写一段就 `UnknownHostException`。
3. **存储与计算彻底分离**：引擎全部无状态，知识在 catalog。所以 Trino 可以随便重启，SeaTunnel 可以换 Jar，数据不丢。
4. **幂等优先**：所有建模 SQL 写成 `DROP TABLE IF EXISTS` + `CTAS`。重跑不翻倍，补数不用手动清表。
5. **能用 SQL 就不写代码**：13 个调度节点全是 SQL，没有 Shell、没有 Python。少一层运行时，少一类故障。
6. **约定必须落进 YAML**：`nodeSelector`、资源 `limits`、`imagePullPolicy` 写完就在工作负载里，不能只写在文档里——否则下次 `helm upgrade` 就被冲掉。

---

## 三、选型思路与技术栈取舍

选型不是"选最强的"，而是**选在这个内存预算里能跑通、出了问题我能自己排障的**。这一章把每个位置的选择、被否决的方案、以及"什么情况下应该换掉"都写清楚。

### 3.1 四条判据

| 判据 | 具体问法 | 反面案例 |
|---|---|---|
| **跑得起来吗** | 常驻内存 + 峰值内存，能不能塞进 11 GiB | HDFS 三副本 + NameNode，光 JVM 就 8 GiB |
| **有绕不开的外部依赖吗** | 是否强制要 Hadoop / ES / 独立裸盘 | Atlas 要 HBase + Solr；Ceph 要独立 OSD 盘 |
| **和 Iceberg 集成得怎么样** | 官方 connector 是否一等公民 | Delta 在 Trino 435 里支持弱于 Iceberg |
| **出事我能排障吗** | 有没有 HTTP 接口、日志是否可读 | 黑盒的托管服务、二进制协议 |

### 3.2 存储底座：为什么是 MinIO

| 候选 | 结论 | 理由 |
|---|---|---|
| **HDFS** | 否决 | 3 节点跑 HDFS 是负优化：NameNode 单点 + 三副本把 11 GiB 内存和磁盘都吃掉，且无法按需扩盘。它是"多机大集群"的答案，不是"三台小机器"的答案 |
| **Ceph RBD** | 否决 | 需要独立 OSD 盘做 CRUSH，学习环境没有多余裸盘；运维复杂度远超收益 |
| **MinIO** | **选定** | 单进程即 S3，`RELEASE.2024-06-13` 一个 Deployment 就起来；Iceberg / SeaTunnel / Trino / Spark 全部原生支持 S3FileIO |
| **云对象存储** | 不可用 | 内网环境无法出网 |

**代价要认**：单机 MinIO 无纠删码、无多副本，**磁盘坏了数据就没了**。本项目是学习环境，接受这个代价；生产必须换成多节点 MinIO 或真实对象存储——而只要换了 S3 端点，上层一行代码都不用改，这正是选 S3 协议的价值。

### 3.3 表格式：Iceberg 胜出的三个具体原因

| 候选 | 结论 | 理由 |
|---|---|---|
| **Hive 表** | 否决 | 无 ACID、无快照、小文件失控；分区靠目录，改分区要重写数据 |
| **Delta Lake** | 备选 | 能力接近，但 Trino 435 对 Delta 的支持弱于 Iceberg（当时 connector 仍在演进），而本项目的查询主力就是 Trino |
| **Hudi** | 评估后挂起 | 结论是"不用换、只需加一条支线"：Hudi 与 Iceberg 可以共存于同一个 `warehouse/` 目录，但**要额外引入 Hive Metastore**（又一个 JVM 常驻），且支线收益（实时 upsert）在本项目没有消费方。完整评估见 [`docs/存储选型-Hudi评估.md`](docs/存储选型-Hudi评估.md) |
| **Paimon** | 未采纳 | 流式湖仓方向更合适，但生态与 Trino 集成的成熟度在当时不如 Iceberg |
| **Iceberg 1.6.0** | **选定** | 快照隔离 + 时间旅行 + 隐藏分区 + 列级统计；关键是 **catalog 与引擎解耦**，Trino/Spark/Kyuubi 都能读同一张表 |

**catalog 的三种实现，为什么选 REST**：

| 实现 | 代价 | 结论 |
|---|---|---|
| Hive Metastore | 要额外的 HMS（thrift 服务 + 元数据库），多一个 JVM 常驻 | 否决：内存预算不够 |
| JDBC Catalog | 每个引擎各自连 PG，配置分散，schema 容易不一致 | 否决：三份配置必然漂移 |
| **REST Catalog** | 一个无状态的 HTTP 服务，`tabulario/iceberg-rest:1.6.0` | **选定**：引擎侧只填一个 URL，`GET /v1/namespaces` 就能验证通没通 |

### 3.4 计算引擎：Trino 当主力，Spark 旁挂

| 候选 | 定位 | 结论 |
|---|---|---|
| **Trino 435** | 交互式 MPP、跨 catalog 联邦 | **主力**：ODS→DWD→DWS→ADS 全部建模 SQL 都用它跑，一条 `CREATE TABLE AS SELECT` 横跨 PG 和 Iceberg |
| **Spark 3.5.1** | 大 shuffle、复杂 ETL、机器学习 | **旁挂**：Operator 部署验证通过，但主链路没有必须用它不可的作业（1.4M 行 Trino 秒级完成） |
| **Flink** | 流处理、实时入湖 | **暂缓**：没有实时需求，且要开 PG `wal_level=logical` 需重启 PG；内存也不允许再起一套（教程 06 已验证可用） |
| **Doris** | 高并发点查、实时 OLAP | **旁挂**：适合"结果表导进去做秒级看板"，不适合湖上分层建模（要反复导数）；当前停机省内存 |
| **ClickHouse** | 同上，单表极快 | 未部署：JOIN 弱、运维重，和数据湖模型契合度低 |

**Trino 的代价必须写下来**：它对内存极其敏感，`EXCEEDED_LOCAL_MEMORY_LIMIT` 是家常便饭。本项目的调法是 `query.max-memory=4GB`、`query.max-memory-per-node=1GB`，写入端控制单文件 128~256 MB。这也是为什么大作业要留给 Spark——**Trino 擅长的是"扫得动"，不是"算得狠"**。

### 3.5 数据集成：双通道，不是二选一

| 候选 | 结论 | 理由 |
|---|---|---|
| **DataX** | 否决 | 单机、无分布式、无断点续传；阿里系但生态停在工具级别 |
| **Flink CDC** | 暂缓 | 能力强（全量+增量一体），但需要 PG 开逻辑复制（重启 PG），且要常驻一套 Flink 集群 |
| **SeaTunnel 2.3.8** | **入湖主通道** | 引擎可插拔（Zeta/Flink/Spark）、有 checkpoint、配置文件即作业；BATCH 全量足够 |
| **Trino CTAS** | **层间主通道** | 零额外组件，跨 catalog 直接建表；对"已经在湖里的表"这是最短路径 |
| **Kafka Connect** | 未用 | Kafka 已整体拆除（教程 03 验证完即拆），不保留常驻中间件 |

**为什么最终是"SeaTunnel 入湖 + Trino CTAS 建模"的组合**：入湖要跨异构系统、要管连接池和脏数据，这是集成框架的活；层间建模本来就在同一个 catalog 里，再起一个作业框架纯属浪费。实测 1.4M 行的 DWD 用 Trino 跑完只要十几秒，没有任何理由上 Spark。

### 3.6 调度：DolphinScheduler 而不是 Airflow

| 候选 | 结论 | 理由 |
|---|---|---|
| **K8S CronJob** | 先用过，降级为备份 | 最轻：一个 YAML 一条 cron。但**没有依赖编排**，只能靠错开时间来"假装"有 DAG；补数、告警、重跑都要自己写 |
| **Airflow** | 否决 | 能力强但要 scheduler + webserver + 元数据库三件套，Python DAG 对 SQL 型任务反而绕 |
| **Azkaban** | 否决 | 社区活跃度低 |
| **DolphinScheduler 3.2.1** | **选定** | 可视化 DAG、原生 SQL 节点、单镜像 standalone 就能跑（内存 ~1.5 GiB）；Worker 分组、失败重试、补数都是内置的 |

**代价**：standalone 用的是 H2 **内存库**，重启即丢工作流定义。规避办法是导出 JSON 备份（本项目已导出）。生产要换 PostgreSQL 元数据库 + 集群模式。

### 3.7 元数据与血缘：接受 DataHub 的"重"

| 候选 | 结论 | 理由 |
|---|---|---|
| **Apache Atlas** | 否决 | 依赖 HBase + Solr + Kafka，光存储层就 3 个组件，完全超出预算 |
| **Amundsen** | 否决 | 血缘能力弱，社区活跃度下降 |
| **自建（MySQL + 简单 UI）** | 否决 | 存表级血缘够用，但**列级血缘、影响分析、图谱交互**都要自己写，成本远高于部署 DataHub |
| **DataHub v1.9.0** | **选定** | 血缘 UI 是同类最好的；缺点也明确：要 OpenSearch + Kafka + MySQL 三件套，常驻 ~3.6 GiB |

**这笔账怎么算**：3.6 GiB 换"能点开看血缘、能做影响分析"，是这套架构里最贵的单项支出。所以它被设计成**可停可起**：不用时 `scale 0`，需要做治理时再拉起来（命令见 13.3 节）。

### 3.8 服务网关：APISIX

| 候选 | 结论 | 理由 |
|---|---|---|
| **Nginx** | 否决 | 做反向代理够用，但动态上游、鉴权插件、限流都要改配置文件重载 |
| **Kong** | 备选 | 能力对等，但社区版部分插件受限，DB-less 模式下配置略繁琐 |
| **APISIX 3.8** | **选定** | 有完整的 K8S CRD（`ApisixRoute`），配置即资源；插件生态（限流、鉴权、日志）开箱可用 |

当前它处于**停机**状态：数据 API 这一环还没有真实消费方，留着只是占内存（教程 13 已验证可用，实验前拉起即可）。

### 3.9 被否决方案一页纸

| 方案 | 否决理由 | 什么情况下应该重新考虑 |
|---|---|---|
| HDFS 做存储底座 | 3 节点是负优化，NameNode 单点 + 三副本吃内存 | 节点数 ≥ 10 且已有 Hadoop 运维能力 |
| Hive Metastore 做 catalog | 多一个 JVM 常驻，内存不够 | 已有存量 Hive 表要纳管 |
| Flink CDC 做实时入湖 | 无实时需求 + 要重启 PG + 内存不够 | 业务要求分钟级时效 |
| Spark 做主力建模 | 1.4M 行数据用 Spark 是杀鸡用牛刀，提交开销 > 计算 | 单作业数据量到 GB~TB 级，或要做复杂 shuffle |
| Airflow 做调度 | 三件套内存成本高，SQL 任务不友好 | 需要跨系统复杂编排 + Python 生态 |
| Atlas 做元数据 | 依赖 HBase/Solr，装不下 | 已有 Hadoop 生态 |
| 自建血缘系统 | 列级血缘与影响分析自研成本过高 | 只需要表级血缘且不想引入 3.6 GiB 开销 |
| 集群模式部署 DS/DataHub | 单机都跑不满，集群是浪费 | 有 SLA 要求、需要 HA |

### 3.10 关键架构决策记录（ADR）

把"当时为什么这么定"记下来，比记住结论更重要——因为前提会变。

| 编号 | 决策 | 背景 | 代价（要认的） | 何时该推翻 |
|---|---|---|---|---|
| A1 | 存储走 S3 协议而不是 HDFS | 出网被封 + 内存紧张 + 需要按需扩 | 单机 MinIO 无冗余 | 磁盘可靠性成为瓶颈时 |
| A2 | 表格式 Iceberg + REST Catalog | 要 ACID、要引擎无关 | REST 服务多一个组件要保活 | 需要流式 upsert 时考虑 Paimon/Hudi |
| A3 | Trino 作主力计算 | 建模 SQL 需要跨源、要快 | 内存敏感，大 shuffle 会挂 | 单作业数据量上一个数量级 |
| A4 | 集成用 SeaTunnel + Trino CTAS | 入湖跨源、层间同源 | 两条路径两套知识 | 有实时需求时补 Flink CDC |
| A5 | 调度用 DS standalone + 纯 SQL | 需要 DAG 与可视化 | H2 内存库，重启丢定义 | 需要多团队协作/HA |
| A6 | 血缘用 `sql-queries` source 补链 | trino source 不解析 SQL | 多一步离线解析，需人工触发 | DataHub 官方支持 Trino SQL 血缘后 |
| A7 | 有状态组件与节点绑死 | local-path 的 PV 不可迁移 | 节点故障即不可用 | 换成网络存储后 |
| A8 | 全量镜像自建 Harbor | docker.io 被污染 | 每次升级要手工同步镜像 | 出网恢复或有可用镜像代理 |

### 3.11 能力边界：这套东西**不能**做什么

诚实地划边界，比吹能力有用。下表左边是现状，右边是上生产必须补的。

| 维度 | 当前实现 | 生产要求 | 差距 |
|---|---|---|---|
| 可用性 | 全组件单副本，节点故障即中断 | 3 副本 + PDB + 反亲和 | **大** |
| 存储可靠性 | local-path 本地盘，无副本 | 分布式存储 / 对象存储多副本 | **大** |
| 计算扩展 | 1 coordinator + 1 worker | 多 worker + 资源组隔离 | 中 |
| 安全 | 明文密码、无 TLS、Trino 任意用户名可登录 | TLS + LDAP/OIDC + RBAC + Secret 管理 | **大** |
| 多租户 | 无（一个 DS 项目、一个 Trino catalog） | 资源组 + 队列 + 库级授权 | 大 |
| 实时链路 | 无（Flink 仅供验证） | Flink CDC + 流式湖表 | 中 |
| 数据质量 | 无 | 规则引擎 + 阻断式校验 | 中 |
| 元数据采集 | 手工触发 `datahub ingest` | 调度化 + 变更实时推送（MCE） | 小 |
| 数据服务 | APISIX 已部署但停机 | 上线 + 限流 + 鉴权 + SLA | 小 |
| 监控告警 | 有指标看板，无业务告警规则 | SLO + 告警通道 + On-call | 小 |

**一句话总结这套架构的定位**：它是一条**完整但单薄**的数据链路——每一环都真实跑通过、都能排障、都有数据佐证，但没有一环是为高可用准备的。它的价值在于把"数据中台到底由哪些环节组成、每个环节会怎么坏"讲清楚，而不是提供一个能直接上生产的模板。

---

## 四、K8s 集群：三台虚拟机从裸机到 Ready

> **致谢**
>
> 这套三节点集群的搭建方式，以及后来所有"**先看节点水位 → 再看 events → 最后翻容器日志**"的排障顺序，都来自 **韩先超老师**（51CTO 学院 Kubernetes 架构师）的课程体系。本项目的 K8s 部分，本质上是一份跟着课程做出来的学习笔记。
>
> 课上那句"集群不是装完就完事，得能定位到是哪一层出的问题"，在后面每一章里都被反复验证：数据组件报的错，一半以上根因不在组件，而在集群的资源、调度或网络。所以这一章不写"如何 copy 一段命令"，而是把**三台机器的真实状态**和**为什么这么配**一起记下来。
>
> 如果你已经跟过韩老师的课，可以直接跳到 [4.5 集群现状实测](#45-集群现状实测) 看数据对比。

### 4.1 三台虚拟机的真实规格

不是云主机、不是物理机，是 **VMware 里跑的三台 CentOS 7 虚拟机**，跑在一台 12 代 i9 的笔记本上。

| 项目 | xianchaomaster1 | xianchaonode1 | xianchaonode2 |
|---|---|---|---|
| IP | 192.168.40.180 | 192.168.40.181 | 192.168.40.182 |
| 角色 | 控制面（`control-plane`） | 工作节点 | 工作节点 |
| vCPU | 8 | 8 | 8 |
| 内存（`free -m` 实测） | **3770 MiB ≈ 3.7 GiB** | **11834 MiB ≈ 11.5 GiB** | **11834 MiB ≈ 11.5 GiB** |
| 磁盘 | `sda` 100 G → `/` 50 G + `/home` 46 G | `sda` 100 G → `/` 50 G（已用 83%） | `sda` 100 G → `/` 50 G（已用 54%） |
| 操作系统 | CentOS Linux release 7.9.2009 (Core) | 同左 | 同左 |
| 内核 | 3.10.0-1160.119.1.el7.x86_64 | 同左 | 同左 |
| 虚拟化 | VMware Virtual Platform | 同左 | 同左 |
| CPU 型号（宿主） | 12th Gen Intel Core **i9-12900H**，2 socket × 4 core × 1 thread = 8 vCPU | 同左 | 同左 |
| Swap | **0**（已关闭，K8s 硬要求） | 0 | 0 |
| SELinux | **Disabled** | Disabled | Disabled |
| firewalld | **inactive** | inactive | inactive |
| 时区 | Asia/Shanghai (CST, +0800) | 同左 | 同左 |

三条容易被忽略但影响很大的事实：

1. **三台机的 CPU 是"借"宿主机的**，2 socket × 4 core 的拓扑让 `lscpu` 看起来像双路服务器，实际是同一颗 i9 的 8 个线程。CPU 不是瓶颈（常态占用 10%~20%），**内存才是**。
2. **master 只有 3.7 G**，被 `kube-apiserver` + `etcd` + `controller-manager` + `scheduler` + `calico-node` 吃掉 61%，几乎不能承载业务 Pod。所以本文所有组件都调度到 node1/node2。
3. **node1 的系统盘已用 83%**。`local-path` 的 PV 落在 `/opt/local-path-provisioner`，DataHub 的 MySQL/OpenSearch 数据都在这里 —— 磁盘水位和内存水位一样要盯。

> 宿主机 `/etc/hosts` 三台统一（这是后面所有跨组件访问的基础）：
> ```
> 192.168.40.180   xianchaomaster1
> 192.168.40.181   xianchaonode1
> 192.168.40.182   xianchaonode2
> 192.168.40.132   harbor
> ```

### 4.2 内存为什么是 3.7 G / 11.5 G / 11.5 G

宿主笔记本的内存要同时供宿主系统、IDE 和这三台 VM 使用，而三台 VM 合计已切走约 **26.7 GiB**（3.7 + 11.5 × 2），所以只能这么分：

| 节点 | 分到的内存 | 理由 | 实际占用 |
|---|---|---|---|
| master1 | 3.7 G | 只需要跑控制面 + etcd，不含任何数据组件 | 61% |
| node1 | 11.5 G | 放 DataHub（PVC 绑死此节点，6 组件约 3.6 G）+ 监控栈 + Kyuubi + Iceberg REST | 67% |
| node2 | 11.5 G | 放 Trino（coordinator 2 G + worker 6.3 G）+ PG + MinIO + DS | 48% |

**代价必须说清楚**：单 master，**没有 HA**。master 挂了集群就不可用，etcd 只有一个副本，磁盘坏了元数据就没了。这在生产上完全不可接受，但在学习环境里换来的是"能用 3.7 G 换一个节点出来跑业务"。第 3.11 节「能力边界」把这类妥协列成了对照表。

也正因为内存这么紧，才有了后面一系列"非常规操作"：用 `nodeSelector` 把组件钉死在特定节点、DataHub 用完即停、Trino worker 定期重启释放堆。**架构上的很多设计，本质是被这不到 27 GiB 的可分配内存逼出来的**。

### 4.3 系统初始化（略）

三台机执行同一套九步：关 swap → 关 SELinux → 关 firewalld → 加载 `overlay` / `br_netfilter` / `ip_vs*` → 打开 `ip_forward` 与 `bridge-nf-call-iptables` → 时间同步 → 主机名与 hosts → 换 aliyun yum 源 → 清理 postfix / NetworkManager。

这几步和任何一份 K8s 安装教程都一样，照着抄没有信息增量，**此处略**，完整命令见 [`tutorials/00-cluster-baseline.md`](tutorials/00-cluster-baseline.md)。

只留一条与本项目强相关的：`ip_vs*` 模块必须提前加载。它的意义在下一节才显现——kube-proxy 要切到 IPVS 模式，而这套集群能在不到 27 GiB 内存里扛住十几个 Service，靠的就是 IPVS 的转发效率；模块没加载，切模式会直接失败。

### 4.4 容器运行时：containerd 1.6.33 与完整镜像配置（公开）

K8s 1.25 已经移除 dockershim，**集群节点的运行时是 containerd，不是 Docker**。装的是 `containerd.io-1.6.33-3.1.el7`。

Docker 并没有消失，只是退了役：它只留在两台"搬运工"机器上，负责拉取 → 打标签 → 推 Harbor，节点侧一律不跑 Docker。

| 机器 | Docker 版本 | 角色 |
|---|---|---|
| `192.168.40.132`（Harbor 宿主机） | 19.03.7 | 镜像中转：从加速通道拉 → `tag` → `push` 到本地 Harbor |
| `192.168.40.180`（master1） | 26.1.4 | 临时构建 / `docker save` 排查用；节点运行时仍是 containerd |
| node1 / node2 | 未安装 | 只有 containerd 1.6.33 |

#### containerd：三处必改，错一处就 `CrashLoopBackOff`

```bash
yum install -y containerd.io-1.6.33
containerd config default > /etc/containerd/config.toml

# ① cgroup 驱动必须是 systemd —— 与 kubelet 的 cgroupDriver 保持一致
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/' /etc/containerd/config.toml

# ② sandbox 镜像走国内源（默认 registry.k8s.io 在本环境拉不动）
sed -i 's#sandbox_image = ".*"#sandbox_image = "registry.aliyuncs.com/google_containers/pause:3.7"#' \
  /etc/containerd/config.toml

# ③ 信任自建 Harbor —— 1.6 用 certs.d 新布局，不要去改 config.toml 里的 mirrors
mkdir -p /etc/containerd/certs.d/harbor:443
cat > /etc/containerd/certs.d/harbor:443/hosts.toml <<'EOF'
server = "https://harbor:443"

[host."https://harbor:443"]
  capabilities = ["pull", "resolve", "push"]
  skip_verify = true
EOF

systemctl enable --now containerd && systemctl restart containerd
```

改完的两行在文件里长这样（`grep` 可复核）：

```toml
    sandbox_image = "registry.aliyuncs.com/google_containers/pause:3.7"   # 第 63 行
            SystemdCgroup = true                                          # 第 127 行
```

节点上验收（三台都应一致）：

```bash
crictl version
#   Version:  0.1.0
#   RuntimeName:  containerd
#   RuntimeVersion:  1.6.33
grep -n 'SystemdCgroup' /etc/containerd/config.toml   # true，且与 kubelet-config 的 cgroupDriver 相同
```

#### docker.io 的加速通道（公开）

`certs.d` 只解决 Harbor；官方镜像还是得走加速。本集群在节点上给 `docker.io` 单独配了阿里云镜像（`/etc/containerd/certs.d/docker.io/hosts.toml`）：

```toml
[host."https://9pgsdx34.mirror.aliyuncs.com",host."https://registry.docker-cn.com"]
  capabilities = ["pull"]
```

> `9pgsdx34` 是这个阿里云账号自己的加速地址，**公开出来是可以用的，但会被共享限速**。自己复现时请到阿里云「容器镜像服务 → 镜像加速器」领一个属于你的地址替换掉，格式完全一样。
>
> 这条只是"能用"，不是"稳"：本环境对 `docker.io` 的 DNS 是双重污染的（`registry-1.docker.io` 解析到境外错误 IP，连阿里 DoH 也被劫持），加速通道时通时不通。所以真正的解法是下一节的 Harbor——**15 个组件的镜像全部走内网，一个都不从 docker.io 拉**。

#### Docker 侧的 daemon.json（公开）

中转机和 master1 各有一份 `/etc/docker/daemon.json`，两个作用：指定加速源、把自建 Harbor 设为 insecure（Harbor 用的是自签证书，且 `harbor:443` 这个域名没有 SAN，Docker 会拒绝 push）。

master1（`192.168.40.180`，Docker 26.1.4）：

```json
{
  "registry-mirrors": [
    "https://docker.xuanyuan.me",
    "https://docker.1ms.run",
    "https://docker.m.daocloud.io"
  ],
  "exec-opts": ["native.cgroupdriver=systemd"],
  "insecure-registries": ["harbor:443", "harbor", "192.168.40.132"]
}
```

Harbor 宿主机（`192.168.40.132`，Docker 19.03.7，只需要能推本机）：

```json
{
  "registry-mirrors": [
    "https://docker.xuanyuan.me",
    "https://docker.1ms.run",
    "https://docker.m.daocloud.io"
  ],
  "insecure-registries": ["192.168.40.132"]
}
```

生效与验证：

```bash
systemctl restart docker
docker info | grep -A3 "Registry Mirrors"
docker info | grep -i "insecure registries"
```

> 三个加速源是当时逐个试出来的可用项（`docker.xuanyuan.me` 最快，`docker.1ms.run` 覆盖全，`docker.m.daocloud.io` 兜底）。它们会失效，失效就换，格式不变。
>
> 注意 `native.cgroupdriver=systemd` 只在 master1 上有——因为 master1 的 Docker 与 kubelet 共存（Docker 只是工具，kubelet 用 containerd），cgroup 驱动不一致会互相踩。两个工作节点没装 Docker，不需要这一项。

上面三份配置的原文都放在 [`scripts/registries/`](scripts/registries/)，可直接 `scp` 到目标机。

### 4.5 集群现状实测

| 节点 | 角色 | Kubelet | 可分配内存 | CPU 使用 | 内存使用 | Pod 数 |
|---|---|---|---|---|---|---|
| xianchaomaster1 | control-plane | v1.25.0 | 3.59 GiB | 20% | **61%** | 8 |
| xianchaonode1 | worker | v1.25.0 | 11.46 GiB | 13% | **67%** | 17 |
| xianchaonode2 | worker | v1.25.0 | 11.46 GiB | 10% | **48%** | 19 |

- 运行时：containerd **1.6.33**，`cgroupDriver: systemd`
- 网络：Calico **3.18.0**，Pod CIDR `10.244.0.0/16`，kube-proxy **IPVS**
- 存储：Rancher `local-path`（默认 StorageClass），PVC 跟随节点
- 入口：ingress-nginx NodePort `30280 / 31516`
- 负载：**44 个 Pod（39 Running + 5 Completed）**，20 个命名空间
- 已连续运行 29 天，节点 Ready

> 这一版的 `kubeadm init` / 节点 join / Calico 与 IPVS 的切换命令不再展开（和 4.3 同理，属于标准动作），只把**此集群实际用的参数**记在这里以便对照：`kubernetesVersion: v1.25.0`、`podSubnet: 10.244.0.0/16`、`serviceSubnet: 10.96.0.0/12`、`imageRepository: registry.cn-hangzhou.aliyuncs.com/google_containers`；CNI 是 Calico 3.18.0（`docker.io/calico/node:v3.18.0`），kube-proxy 由 `mode: ""` 改为 `mode: "ipvs"`。完整步骤见 [`tutorials/00-cluster-baseline.md`](tutorials/00-cluster-baseline.md)。

master 上到底有什么（很多人以为控制面很闲，其实 3.7 G 已经被吃掉 61%）：

```
kube-system   calico-node-vqjqr
kube-system   coredns-7f8cbcb969-f4h4t
kube-system   etcd-xianchaomaster1
kube-system   kube-apiserver-xianchaomaster1
kube-system   kube-controller-manager-xianchaomaster1
kube-system   kube-proxy-bpn42
kube-system   kube-scheduler-xianchaomaster1
monitoring    kps-prometheus-node-exporter-5gj6w
```

> 随时可以自己复核，一条命令导出全部实测值：
> ```bash
> scripts/dump-cluster-state.sh > state.md     # 节点/水位/版本/NodePort/Pod 分布
> scripts/preflight-check.sh                   # 有异常直接标 [WARN]
> ```

### 4.6 命名空间规划（一组件一命名空间）

集群里每个组件独占一个命名空间——删组件一条命令清干净，排查时 `kubectl get pods -n trino` 只看一个组件。

```bash
# 幂等创建（已存在不报错）
for ns in minio postgresql iceberg kafka seatunnel flink spark trino kyuubi \
          doris dolphinscheduler datahub apisix monitoring; do
  kubectl create ns $ns --dry-run=client -o yaml | kubectl apply -f -
done
```

> **跨命名空间访问必须写全称**：`pg-postgresql.postgresql.svc.cluster.local:5432`。这是最容易踩的坑——Spark/Flink 作业跑在别的 ns，连 PG、MinIO 少写一段域名就解析失败。

### 4.7 访问入口（实测 NodePort 清单）

| 组件 | NodePort | 地址示例 | 账号 |
|---|---|---|---|
| MinIO Console | 9001 → **30901** | `http://<master-ip>:30901` | admin / minio12345 |
| Trino UI | 8080 → **30880** | `http://<master-ip>:30880/ui/` | 任意用户名 |
| DolphinScheduler | 12345 → **31345** | `http://<master-ip>:31345/dolphinscheduler/ui/` | admin / dolphinscheduler123 |
| DataHub | 9002 → **30745** | `http://<master-ip>:30745` | datahub / datahub |
| Grafana | 80 → **30300** | `http://<master-ip>:30300` | admin / prom-operator |
| Prometheus | 9090 → **30909** | `http://<master-ip>:30909` | - |
| Iceberg REST | 8181 → **30818** | `http://<master-ip>:30818/v1/config` | - |
| APISIX Gateway | 80 → **31900** | - | - |
| PostgreSQL | 5432 → **30432** | - | iceberg / ice@2026 |
| ingress-nginx | 80 → **30280** | - | - |

> 集群装配细节见 [`tutorials/00-cluster-baseline.md`](tutorials/00-cluster-baseline.md)；巡检与补丁脚本见 [`scripts/`](scripts/)。

### 4.8 各组件的实际界面（实测截图）

| MinIO 控制台（warehouse 桶 117 对象） | Trino 集群总览（Trino 435） |
|---|---|
| ![MinIO](screenshots/01-minio-console.png) | ![Trino](screenshots/02-trino-ui.png) |

| DolphinScheduler 首页（15 任务成功） | Grafana 集群资源看板 |
|---|---|
| ![DS](screenshots/03-dolphinscheduler.png) | ![Grafana](screenshots/04-grafana-cluster.png) |

---

## 五、组件清单与版本矩阵

所有镜像统一存放在自建 Harbor（`harbor:443`），集群只认内网——这是绕开 docker.io 网络封锁最彻底的方案。下表版本均为**实测镜像 tag**，照抄不会 `ImagePullBackOff`。

| 组件 | 版本（镜像 tag） | 命名空间 | 作用 | 教程 |
|---|---|---|---|---|
| MinIO | RELEASE.2024-06-13T22-53-53Z | minio | S3 对象存储 | [01](tutorials/01-minio.md) |
| PostgreSQL | 15.6 | postgresql | 各组件的元数据库 | [02](tutorials/02-postgresql.md) |
| Iceberg REST | tabulario/iceberg-rest:1.6.0 | iceberg | 表格式 Catalog | [04](tutorials/04-iceberg.md) |
| SeaTunnel | 2.3.8 | seatunnel | 批量集成 | [05](tutorials/05-seatunnel.md) |
| Trino | 435 | trino | SQL 查询、跨源联邦 | [08](tutorials/08-trino.md) |
| Spark Operator | controller:2.5.2 | spark-operator | 批处理作业 | [07](tutorials/07-spark.md) |
| Kyuubi | 1.9.2 | kyuubi | JDBC/REST 查询服务 | [09](tutorials/09-kyuubi.md) |
| DolphinScheduler | standalone-server:3.2.1 | dolphinscheduler | 调度 | [11](tutorials/11-dolphinscheduler.md) |
| DataHub | v1.9.0 | datahub | 元数据与血缘 | [12](tutorials/12-datahub.md) |
| APISIX | 3.8.0 | apisix | 数据 API 网关 | [13](tutorials/13-apisix.md) |
| kube-prometheus-stack | 48.3.3 | monitoring | 监控 | [14](tutorials/14-prometheus-grafana.md) |
| Doris | operator 24.2.0 | doris | OLAP | [10](tutorials/10-doris.md) |
| Flink Operator | 1.9.0 | flink | 流计算（可选旁路） | [06](tutorials/06-flink.md) |

> **为什么自建 Harbor？** 本环境的 docker.io 被 DNS 双重污染（`registry-1.docker.io` 解析到境外错误 IP，连阿里 DoH 也被劫持），改 hosts 无解。唯一稳的路子是中转机从镜像加速通道拉取 → 打标签 → 推 Harbor → 集群只从 Harbor 拉。镜像清单与同步脚本见 [`manifests/`](manifests/) 与教程 00。

---

## 六、部署路线总览

按依赖关系分 6 个阶段，每阶段有明确验收标准，跑通再进下一阶段：

```
阶段0 底座       阶段1 存储/接入      阶段2 计算/查询      阶段3 调度       阶段4 治理        阶段5 监控/服务
local-path   →   MinIO           →   Trino           →   DolphinScheduler → DataHub     →   Prometheus/Grafana
metrics-server   PostgreSQL          Spark Operator      （纯SQL工作流）    （血缘采集）      APISIX / Kyuubi
Harbor           Iceberg REST        Kyuubi
                 SeaTunnel
```

```mermaid
graph LR
  A[阶段0 底座<br/>storage/metrics/harbor] --> B[阶段1 存储/接入<br/>MinIO/PG/Iceberg/SeaTunnel]
  B --> C[阶段2 计算/查询<br/>Trino/Spark/Kyuubi]
  C --> D[阶段3 调度<br/>DolphinScheduler]
  D --> E[阶段4 治理<br/>DataHub]
  E --> F[阶段5 监控/服务<br/>Prometheus/APISIX]
```

---

## 七、从零开始：底座与环境

集群本身（三台 VM、containerd、kubeadm、Calico）怎么搭，见 [第四章](#四k8s-集群三台虚拟机从裸机到-ready)。这一章只补**装数据组件之前必须有的两块底座**——缺了它们，后面所有 PVC 会一直 Pending、所有资源视图都是空的。

### 7.1 StorageClass（必做）

```bash
# 部署 local-path-provisioner（用宿主机本地盘，最适合单机学习）
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.24/deploy/local-path-storage.yaml
kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
```

**三条使用约束**（后续所有组件都受它影响）：
1. PV 绑定在 Pod 首次调度到的节点，**Pod 重启可能调度到别的节点导致挂载失败**——有状态组件必须加 `nodeSelector` 固定节点；
2. 数据在 `/opt/local-path-provisioner/` 下，删 PVC 即删数据；
3. PVC 必须等一个 Pod 来消费才会绑定（`WaitForFirstConsumer`），此时 Pending **属正常**。

### 7.2 metrics-server（强烈建议）

没有它 `kubectl top` 全报错，无法巡检内存——这是本集群最需要的指标。

```bash
# 官方清单 + 三个补丁：镜像换国内源、加 --kubelet-insecure-tls、降低资源
kubectl apply -f components-cn.yaml   # 详见教程 00
kubectl top nodes   # 能出数字即成功
```

> `--kubelet-insecure-tls` 必须加：kubeadm 集群 kubelet 用自签证书，metrics-server 默认校验 CA 会永远 NotReady。

---

## 八、组件部署要点（按教程索引）

15 篇分册覆盖了每个组件的"定位 → 概念 → 部署 → 验证 → 坑"。**每篇里的 YAML 已经抽成可执行文件放在 [`manifests/`](manifests/)**——想直接 apply 的，看 [`manifests/README.md`](manifests/README.md)（含 apply 顺序、Helm values、校验记录）。

这里只给**关键约束**，避免照抄时翻车：

| 组件 | 一句话要点 | 关键坑（详见教程） |
|---|---|---|
| **MinIO** | 单 Deployment + NodePort，bucket `warehouse` | NodePort 不能用 127.0.0.1 访问，必须节点 IP |
| **PostgreSQL** | 手写 StatefulSet，`PGDATA` 带子目录 | `PGDATA=/var/lib/postgresql/data/pgdata`，否则 local-path 非空目录 initdb 失败 |
| **Iceberg REST** | env 前缀 `CATALOG_`，`__` 转 `-` | `CATALOG_S3_PATH__STYLE__ACCESS`（双下划线！单下划线会静默忽略） |
| **SeaTunnel** | 必须补 `iceberg-aws` jar 并合并进 connector | 官方镜像不带 S3 支持，需合并 jar + 子加载器 |
| **Trino** | Helm chart 1.45.0，`catalogs` 字段（非 additionalCatalogs） | S3FileIO 缺 region 报 `Unable to load region` |
| **Spark Operator** | controller 2.5.2（2.6.0 CRD 超 K8S 1.25 CEL 预算） | catalog 名不能与 ns 同名 |
| **DolphinScheduler** | standalone-server 3.2.1 单镜像 | 默认 `-XX:-UseContainerSupport` 不认 cgroup，必改 |
| **DataHub** | v1.9.0 拒 ES7，用 OpenSearch 2.19.5 | prerequisites release 名必须叫 `prerequisites` |
| **Kyuubi** | 官方镜像是 binary 版，无 Spark runtime | 需 initContainer 从 spark 镜像复制 jar |
| **Doris** | operator 24.2.0 | CRD 必须 `kubectl create`（apply 超 262144B） |

> Iceberg REST Catalog 起来后，`GET /v1/namespaces` 应返回已建的 schema 列表（本项目实测 5 个：`ods` / `dwd` / `dws` / `ads`，外加教程 04 建表验证用的 `demo`），这是判断 Catalog 与 PG、MinIO 是否打通的最快方式：
>
> ```bash
> curl -s http://192.168.40.180:30818/v1/namespaces | python -m json.tool
> ```
>
> 注意必须用**节点 IP**：这套集群 kube-proxy 是 IPVS 模式，NodePort 不监听 `127.0.0.1`，写 localhost 会拿到空响应。

![Iceberg REST 校验](screenshots/08-iceberg-rest.png)

---

## 九、数仓分层与建模：一条真实的数据链路

这是本项目的主线。业务库（PostgreSQL `platform.ecommerce`）的 5 张源表，经 SeaTunnel 全量入湖到 Iceberg ODS 层，再用 Trino 逐层 CTAS 加工到 DWD → DWS → ADS。

> 完整的建模设计——业务场景、Kimball 四步法、13 张表的粒度与分区、每层 SQL 与设计理由、验证方法、建模踩坑——单独成篇：[**电商数仓四层建模设计（ODS / DWD / DWS / ADS）**](docs/电商数仓四层建模设计.md)。下面只讲串起这条链路的关键决策。

### 9.1 分层设计

| 层级 | 存储 | 更新方式 | 说明 |
|---|---|---|---|
| **ODS** | Iceberg | 全量/CDC upsert | 贴源，保留原始字段 |
| **DWD** | Iceberg | 分区覆盖（幂等） | 明细宽表，指标口径在此收敛一次 |
| **DWS** | Iceberg | 分区覆盖 | 按主题+粒度聚合 |
| **ADS** | Iceberg | 覆盖写入 | 面向应用的指标结果 |

**建模原则**：`net_amount`、`charged_amount` 这类派生指标**只在 DWD 算一次**，下游 DWS/ADS 全部引用，避免多处口径不一致。

落到对象存储上，这四层就是 MinIO `warehouse` 桶下的四个前缀——`ods` / `dwd` / `dws` / `ads`，建 schema 时由 Iceberg 自动创建，不是手工规划目录：

![MinIO warehouse 桶：四层对应四个前缀](screenshots/12-minio-bucket.png)

> 排查"表在但查不到数据"时，先看对应前缀下有没有 Parquet 文件，比在 Trino 里猜快得多。

### 9.2 实测数据规模（当前集群真实行数）

| 表 | 层 | 行数 |
|---|---|---|
| `ods.ods_orders` | ODS | 361,406 |
| `ods.ods_order_items` | ODS | 1,445,046 |
| `dwd.dwd_order_detail` | DWD | 1,445,046 |
| `dws.dws_customer_1d` | DWS | 360,220 |
| `ads.ads_region_sales` | ADS | 100 |

Iceberg schema 清单（实测）：`ods` / `dwd` / `dws` / `ads` / `demo`。

### 9.3 一条 ODS 入湖 SQL（纯 SQL 跨 catalog CTAS）

DolphinScheduler 走纯 SQL 路线，ODS 入湖直接用 Trino 跨 catalog CTAS，**不需要 Shell 节点**：

```sql
-- postgresql.ecommerce.src_* → iceberg.ods.*
DROP TABLE IF EXISTS iceberg.ods.ods_order_items;
CREATE TABLE iceberg.ods.ods_order_items AS
SELECT
  order_item_id,
  order_id,
  part_id,
  CAST(quantity AS bigint) AS quantity,   -- PG integer → ODS bigint，必须 CAST
  extendedprice,
  discount
FROM postgresql.ecommerce.src_order_items;
```

> **坑**：PG 的 `quantity` 是 `integer`，Iceberg ODS 设计成 `bigint`，不加 `CAST` 会因类型不一致失败。这是实测踩出来的。

### 9.4 DWD 宽表（指标口径收敛点）

```sql
DROP TABLE IF EXISTS iceberg.dwd.dwd_order_detail;
CREATE TABLE iceberg.dwd.dwd_order_detail AS
SELECT
  oi.order_id, oi.part_id, o.customer_id,
  oi.quantity, oi.extendedprice, oi.discount,
  oi.extendedprice * (1 - oi.discount) AS net_amount,   -- 口径只算一次
  o.order_date
FROM iceberg.ods.ods_order_items oi
JOIN iceberg.ods.ods_orders o ON oi.order_id = o.order_id;
```

完整的 13 个 SQL 文件（5 ODS + 8 跑数）见 [`manifests/sql/`](manifests/sql/)。

---

## 十、调度落地：DolphinScheduler 纯 SQL 工作流

### 10.1 DAG 设计

```
5× ODS CTAS（并行）
      │
   ods_ready
      │
     dwd
      │
  ┌───┼───┐
3× dws（并行）
      │
  ┌───┼───┬───┐
4× ads（并行）
```

13 个 SQL 节点，全靠定时错开依赖：**01:30 ODS → 02:00 DWD → 02:30 DWS → 03:00 ADS**。

跑起来是这样（实测甘特图，全绿 = 全部 SUCCESS）：

![DolphinScheduler 电商数仓 13 节点甘特图](screenshots/16-dolphinscheduler-dag.png)

*读法与上面 DAG 对应：5 个 `ods_*` 在 16:39:20 同时起跑 → 全部结束后 `ods_ready` 才触发 → `dwd_order_detail` 接上 → 3 个 `dws_*` 并行 → 4 个 `ads_*` 收尾。整条链路 16:39:19 → 16:40:56，约 1 分 37 秒。*

> 截图受浏览器视口宽度限制，左侧任务名前缀有截断（如 `s_customer_m_full` 实为 `ads_customer_monthly_full`），看图形和状态色不受影响。

### 10.2 三个必知配置

1. **SQL 类型必须选「非查询 / NON_QUERY」**——否则 `DROP TABLE IF EXISTS` 走 `executeQuery()` 会报 `Prepared SQL statement is not a query`；
2. **数据源端口不是 8080**：用节点 IP 时写 `jdbc:trino://<master-ip>:30880/iceberg`；集群内写 `jdbc:trino://trino.trino.svc.cluster.local:8080/iceberg`；
3. **DS 容器里没有 kubectl**：若走 Shell 路线调 K8S API，只能用 `curl` + SA token（本项目已改纯 SQL，路线更简单）。

### 10.3 实测结果

首页仪表盘显示 **15 个任务实例全部成功、1 个工作流实例成功**（见下方截图）。三层跑数行数与 9.2 节完全一致，幂等重跑不翻倍。

![DolphinScheduler 首页](screenshots/03-dolphinscheduler.png)

---

## 十一、元数据与血缘：DataHub 全链路溯源

### 11.1 为什么血缘需要在界面上"能查"

跑完数只是第一步。真正的问题是：**`ads_region_sales` 这个数字错了，该去找哪几张表、哪个任务？** DataHub 把表、字段、任务之间的上下游关系画成图，改口径时能一眼看出"影响面"。

实测血缘图（`dwd_order_detail` 为中心，左侧 5 张 ODS 上游，右侧 3 DWS + 4 ADS 下游）：

![DataHub 血缘图](screenshots/05-datahub-lineage.png)

换一个视角，从最上游的 `ods_orders` 出发：`ods_orders → dwd_order_detail → 3 张 dws → 2 张 ads`，节点下方标注的「列 N」是该表的字段数。切到列级模式还能看到逐字段的映射来源（`extendedprice → net_amount` 这类派生就是这么追出来的）：

![DataHub 列级血缘：ods_orders 的下游](screenshots/13-datahub-lineage-orders.png)

### 11.2 一个关键事实：Trino source 不解析 SQL 血缘

这是本项目最深的坑。**DataHub 1.9 的 `trino` source 不解析 SQL 血缘**，它只做"trino 表 ↔ iceberg 物理表"的兄弟映射。recipe 里写 `include_table_lineage: true` 会直接报 `extra_forbidden`。

所以血缘要分四步采集：

| 步骤 | 手段 | 产出 |
|---|---|---|
| 1 表结构 | `trino` source（ods/dwd/dws/ads） | 16 张表 |
| 2 源表 | `postgres` source（platform.ecommerce） | 5 张 src_ |
| 3 **主链路血缘** | 官方 `sql-queries` source 解析 8 条 CTAS | 表级 + 列级血缘 |
| 4 补 SeaTunnel 段 | SDK 直接 emit（不经 Trino，解析拿不到） | 5 条 src_ → ods_ |

**实测结果：37 个 dataset（trino 16 / iceberg 16 / postgres 5），30 条 `upstreamLineage`。** `dwd_order_detail` 上游 5 张 ODS、下游 3 DWS + 4 ADS，`ods_orders` 下游 8 张——链路全线连通。

### 11.3 界面上怎么查（中文界面实测路径）

1. **找表**：任意页面 `Ctrl+K` → 输 `ods_orders`；搜索结果按平台（Trino / iceberg / PostgreSQL）分区，同一张表在不同平台各有一个"身份"。

![DataHub 搜索结果](screenshots/07-datahub-search.png)

2. **进实体**：页签顺序是 列 / 文档 / **数据血缘** / 查询 / 统计 / 质量 / 治理 / 事件；
3. **看血缘**：点「数据血缘」，图默认 fit 视口、字很小，**滚轮放大 1~2 档**；左上游右下游；
4. **两种视图**：**浏览器**（拓扑图逐层展开）与 **影响分析**（只看下游列表，可选依赖度数 1/2/3+）。

影响分析视图（改某张表会影响谁）：

![DataHub 影响分析](screenshots/06-datahub-impact.png)

> 血缘视图状态全在 URL 里（`lineageView=impact`、`is_lineage_mode`），复制地址即可还原。

---

## 十二、避坑知识库（核心沉淀）

**这一节是全文最值钱的部分。** 下面每一条都是实测踩过的坑，按"现象 → 根因 → 修复"整理，可直接当排障手册用。

### 12.1 网络与镜像

| 现象 | 根因 | 修复 |
|---|---|---|
| `docker.io` 镜像永远拉不动 | DNS 双重污染，`registry-1.docker.io` 解析到境外错误 IP，DoH 也被劫持 | 走镜像加速通道 → 推 Harbor → 集群只从 Harbor 拉 |
| `push harbor/hub/x` 报连 docker.io | 镜像名第一段必须含 `.` 或 `:`,否则被当 Docker Hub 命名空间 | 统一写 `harbor:443/...` |
| Harbor 证书 `x509: certificate relies on legacy CN` | 自签证书只有 CN 无 SAN，Go 系客户端只认 SAN | containerd `skip_verify=true` + 装 CA；根治需重签带 SAN |
| `latest` tag 拉取卡住 | K8S 对 `latest` 默认 `imagePullPolicy=Always`，强制回源校验 | 显式写 tag + `IfNotPresent` |

### 12.2 存储与 S3

| 现象 | 根因 | 修复 |
|---|---|---|
| 建表报 `UnknownHostException: warehouse.minio...` | S3FileIO 走了 virtual-host 风格，桶名拼到域名前 | 必须 path-style：`CATALOG_S3_PATH__STYLE__ACCESS=true`（双下划线） |
| `Unable to load region` | S3FileIO 读不到 region | 给 `AWS_REGION` env 或 `s3.region=us-east-1`（SeaTunnel/Spark/Trino/Kyuubi 全踩过） |
| SeaTunnel 报 `ClassNotFoundException: S3FileIO` | 官方镜像不带 iceberg-aws | 合并 `iceberg-aws` + `iceberg-aws-bundle` jar 进 connector jar |
| PVC 一直 Pending 且无事件 | provisioner 的 helper Pod 拉不到 busybox | 改 helperPod 镜像为国内全路径，看 provisioner 日志而非 PVC 事件 |

### 12.3 计算引擎

| 现象 | 根因 | 修复 |
|---|---|---|
| Trino `EXCEEDED_LOCAL_MEMORY_LIMIT` | worker 堆不足 | 按 `query.max-memory-per-node` 调，写入端单文件 128~256MB |
| Spark Operator CRD 装不上 | 2.6.0 的 CRD 超 K8S 1.25 CEL 预算 | 降到 controller 2.5.2 |
| Spark catalog 查不到表 | catalog 名与 namespace 同名吞标识符 | catalog 名不能与 ns 同名（demo → ice） |
| Kyuubi 启动缺 spark-submit | 官方镜像是 binary 版无 Spark runtime | initContainer 从 spark:3.5.1 复制 252 jar |

### 12.4 调度（DolphinScheduler）

| 现象 | 根因 | 修复 |
|---|---|---|
| 工作流运行无实例 | Master 过载保护：JvmMemoryUsedPercentage > 0.9 | 改 `JAVA_OPTS` 加 `-XX:+UseContainerSupport` 降堆 |
| 任务失败 `Prepared SQL statement is not a query` | SQL 类型用了 QUERY，`DROP TABLE` 走 executeQuery | 13 个节点全改 **NON_QUERY** |
| 数据源配不通 | URL 端口写成 8080 | 节点 IP 用 **30880**，集群内用 svc 的 8080 |
| DWS 断链 `worker group not found` | Worker 负载保护 memoryUsage > 0.9（OSHI 把 cache 算已用） | 迁走重负载 Pod 或放宽保护阈值 |
| 日志每秒刷 `V1ConfigMap#Reflector loop failed` | DS 的 SA 对 configmaps 无权限 | 补只读 RBAC（configmaps get/list/watch），热生效 |

### 12.5 元数据（DataHub）

| 现象 | 根因 | 修复 |
|---|---|---|
| 装不上，报 ES7 版本错误 | v1.9.0 拒绝 ES 7.x | 用 OpenSearch 2.19.5 + KRaft + MySQL |
| helm 装失败，提示 release 名 | prerequisites release 名固定 | release 必须叫 `prerequisites` |
| 血缘里没有 SQL 分析结果 | trino source 不解析 SQL 血缘 | 改用官方 `sql-queries` source + JSONL 查询文件 |
| recipe 报 `extra_forbidden` | 写了不支持的字段（`include_usage_stats` 等） | 只保留 `include_tables`/`include_view_lineage`/`include_column_lineage` |

### 12.6 资源与调度冲突

| 现象 | 根因 | 修复 |
|---|---|---|
| 单 worker 节点宕机后另一台也被压死 | 负载全挤到单节点，内存不足 | 关键组件用 `nodeSelector` 分散；本环境 node1≈node2 各 11.4G |
| DataHub 迁不到 node2 | PVC 是 local-path，PV 的 nodeAffinity 绑死 node1 | 有状态组件必须与 PV 同节点 |
| 改 STS 的 nodeSelector 后 Pod 仍 Pending | 旧 Pending Pod 不自动重建 | `kubectl delete pod` 触发重建 |

### 12.7 通用 Shell/工具坑

| 现象 | 根因 | 修复 |
|---|---|---|
| `psql -c "A; B"` 建库失败 | 多语句被包成一个事务，`CREATE DATABASE` 不能在事务里 | heredoc 逐条提交 |
| `kubectl run --rm -i` 抓不到输出 | `--rm` 会立即清理、拿不到 stdout | run → wait Succeeded → logs → delete 三步法 |
| `wait --for=condition=Ready` 对 Succeeded Pod 空等 | 已完成的 Pod 不会 Ready | 用 `--for=jsonpath='{.status.phase}'=Succeeded` |
| busybox `if/then/else` 双分支执行 | `cmd && echo A \|\| cmd2` 在 ash 下会都执行 | `sh -c` 压成一行 + 显式 `if/then/else/fi` |

---

## 十三、运维手册

### 13.1 Kuboard：先看状态，再动手

命令行的 `kubectl` 适合精确操作，但**每天第一眼应该看的是全局水位**——哪台节点内存又上去了、哪个命名空间 Pod 没起来。这一层用 Kuboard 可视化，比逐条敲命令快。

本项目的 Kuboard 跑在**集群外**的一台管理机（Harbor 同机，`http://192.168.40.132`，v4.3.5），不占业务集群资源，通过 Kuboard Agent 纳管 `xianchao-k8s`。

**① 集群状态：一张图看完整水位**

![Kuboard 节点页：三节点 Ready、44 个 Pod、CPU/内存请求与使用](screenshots/10-kuboard-cluster.png)

这一页回答四个问题，而且都是**请求（requests）与实际使用**并排显示：

| 看什么 | 实测值 | 为什么重要 |
|---|---|---|
| 节点总数 / 就绪 | 3 / 3 | 有节点 NotReady 先看 kubelet 与网络插件 |
| 可调度 / 已封锁 | 3 / 3 | 维护时 `cordon` 的节点会显示"已封锁" |
| 容器组 | 44 / 330（13.3%） | 距 Pod 上限还很远；44 个是含 Completed 的总数 |
| CPU 使用 | 5.1 / 24 核（21.1%） | 实际使用低于 requests（5.8 核），配额留有余量 |
| **内存使用** | **15.5 / 26.5 GiB（58.3%）** | 这套栈的真正瓶颈是内存，不是 CPU |

下面的「角色池」按 `控制面 / work` 分池展示：控制面单台 2.2 / 3.6 GiB（60.3%）、work 两台合计 13.3 / 22.9 GiB（58%）。**控制面被业务 Pod 挤到 60% 是高危信号**——本项目的应对是把业务 Pod 用 `nodeSelector` 赶到 node1/node2（见 2.4 与 `scripts/patch-scheduling.sh`）。

**② 容器组：按命名空间定位到具体 Pod**

![Kuboard 容器组：datahub 命名空间 6 个 Pod 全部 1/1](screenshots/11-kuboard-pods.png)

左侧按「集群 / 命名空间」两级树过滤，右侧每个 Pod 一行：就绪比、重启次数、日志、终端、YAML、删除。三个高频用法：

- **看就绪比**：`1/1` 正常；`0/1` 但状态 Running，通常是探针没过（本项目 MinIO 的 readiness 偶尔超时就属于这种）；
- **看日志**：点「日志」直接出容器日志，不用记 `kubectl logs` 的 `-c` 参数；
- **看 YAML**：改 `nodeSelector`、资源限制前先在这里确认当前值，避免 `kubectl edit` 改错层级。

**③ 什么时候回到命令行**

Kuboard 适合"看"和"改单个对象"，不适合"批量"和"可复现"。以下场景仍然用 `kubectl` + `scripts/` 下的脚本：批量打标签/加 `nodeSelector`（`patch-scheduling.sh`）、导出环境快照（`dump-cluster-state.sh`）、按 CronJob 手动触发跑数（`kubectl create job --from=cronjob/...`）。

### 13.2 日常巡检三件套

```bash
kubectl get nodes                          # 节点 Ready
kubectl top nodes                          # 内存/CPU 水位
kubectl get pods -A | grep -vE 'Running|Completed'   # 异常 Pod
```

### 13.3 内存布局（实测稳态）

| 节点 | 内存使用 | 主要负载 |
|---|---|---|
| master1 | ~64% | 仅控制面（apiserver/etcd/scheduler/controller-manager）+ 一个 CoreDNS 副本 |
| node1 | ~67% | DataHub 6 组件（PVC 绑死此节点）+ Prometheus/Grafana/Alertmanager + Kyuubi + iceberg-rest + ingress-nginx |
| node2 | ~48% | Trino coordinator + worker + PG + MinIO + DolphinScheduler + metrics-server + local-path |

> 当前 44 个 Pod（39 Running + 5 Completed）。DataHub 与 Trino worker **不能同处 node1**（会 OOM），已用 `nodeSelector` 写入工作负载固化：**DataHub 6 组件 → node1**、**trino-worker → node2**。trino-coordinator 目前由调度器落在 node2（未固化，因为它是无状态 Deployment，节点漂移后重新调度即可）。改这两处约束请用 `scripts/patch-scheduling.sh`，它会一并处理"STS 的 Pending Pod 不自动重建"这个坑。

用 Prometheus 的 Node/Pod 视图可以看清每个命名空间、每个 Pod 的真实占用，比 `kubectl top` 更细：

![Grafana 节点/Pod 资源](screenshots/09-grafana-node.png)

### 13.4 组件启停（省内存）

```bash
# 停 DataHub（不用时省 ~3.6GiB）
kubectl -n datahub scale deploy dh-datahub-gms dh-datahub-frontend dh-acryl-datahub-actions --replicas=0
kubectl -n datahub scale sts opensearch-cluster-master prerequisites-kafka-controller prerequisites-mysql --replicas=0

# 恢复（顺序：先 STS 再 GMS 再前端）
kubectl -n datahub scale sts opensearch-cluster-master prerequisites-kafka-controller prerequisites-mysql --replicas=1
# 等 3 个 STS Ready 后
kubectl -n datahub scale deploy dh-datahub-gms --replicas=1
# 等 GMS Ready 后
kubectl -n datahub scale deploy dh-datahub-frontend dh-acryl-datahub-actions --replicas=1
```

### 13.5 升级与扩容要点

- **MinIO**：只能新增 pool，不能改已有 pool 盘数；
- **Trino**：改 worker 副本滚动重启，查询会短暂失败，低峰执行；
- **Spark**：调 `dynamicAllocation.maxExecutors`，无需重启 Operator；
- **DataHub**：有状态，扩缩前先确认 PV 所在节点。

---

## 十四、后续迭代方向：从学习环境走向生产基线

当前版本验证的是“功能闭环”：在 3 台低配虚拟机上把 13 个组件串成一条真实数据链路。下一阶段的目标是**可长期运行、可故障恢复、可安全审计**，按以下五条主线推进。硬件升级先行，安全基线贯穿始终，不与高可用改造割裂。

### 14.1 集群控制面全高可用（3 × 16C/64G）

计划将实验环境升级为 **3 台 16 核 / 64 GB 物理机或强隔离虚拟机**，组成全高可用 Kubernetes 集群。

| 领域 | 关键工作 |
|---|---|
| 控制面 | 3 个 control-plane 节点；etcd 采用 3 成员 quorum（更多节点时再评估 5 成员），消除单 master 写入瓶颈 |
| 高可用入口 | API Server 前置 HAProxy + Keepalived VIP（或硬件/云负载均衡）；`kubeadm` 的 `controlPlaneEndpoint` 与 kubelet、客户端统一指向 VIP |
| 节点角色 | 3 台同时保留工作节点能力；通过 taint / 资源配额隔离控制面与业务负载，避免数据组件挤占系统预留资源 |
| 基础设施 | chrony 时间同步、DNS、证书、镜像仓库同步具备冗余；etcd 快照与恢复演练纳入例行运维 |
| 验收门槛 | 任意 master 重启或宕机时，已有业务 Pod 不中断；quorum 内存活时通过 VIP 访问 API Server；etcd 失去 quorum 后按预期进入只读保护 |

### 14.2 Kubernetes 升级到最新稳定版

当前集群为 **Kubernetes v1.25.0 + CentOS 7.9 + containerd 1.6.33**，已不适合继续承载生产化改造。升级目标应设为**实施时 Kubernetes 官方当前稳定版**，而不是一次性跨多个大版本直接升级。

| 阶段 | 关键工作 |
|---|---|
| 兼容性评估 | 核对目标版本对操作系统、内核、containerd、CNI、CSI、Ingress、Metrics Server 及各 Operator 的支持矩阵；检查已移除 API 与 CRD 版本，提前修正 manifests |
| 路线选择 | **优先在新硬件上重建集群**：使用受支持的操作系统与新版 containerd，按最新稳定版部署 3 控制面，再迁移工作负载；现有 CentOS 7 / 内核 3.10 组合不建议作为长期生产基线 |
| 数据与配置备份 | 升级前备份 etcd 快照、kubeconfig、关键 namespace 的 Deployment/StatefulSet/Service/Ingress/PVC 定义、Helm values、Secret 引用关系与存储快照；验证备份可恢复 |
| 集群重建 | 按官方升级矩阵选择受支持的 kubeadm / kubelet / containerd 版本；先建新集群并验证网络、存储、DNS、镜像拉取和监控，再分批迁移 |
| 工作负载迁移 | 先迁移无状态服务，再迁移有状态组件；数据组件先完成存储复制与一致性校验，再切换访问入口；每批迁移保留原环境以便回退 |
| 灰度切换 | 通过 DNS / VIP / Ingress 将业务入口切到新集群，观察错误率、延迟、Pod 重启与 PVC 状态；稳定后再下线旧集群 |
| 回滚策略 | Kubernetes 官方不支持控制面降级，**回滚以切回旧集群和恢复存储快照为主**，不能依赖二进制降级；必须保留旧集群直到验收期结束 |
| 验收门槛 | 所有节点 Ready；目标版本与组件支持矩阵一致；无已移除 API 报错；核心数仓链路、调度、血缘与监控全部通过；执行一次 etcd / 存储恢复演练和单节点故障切换 |

如因条件限制必须原地升级，应严格按 `kubeadm upgrade plan` 逐次升级一个 minor 版本：先逐台升级 control-plane，再逐台 drain / upgrade worker，每步验证 etcd 健康、CoreDNS / CNI / 监控和业务可用性。**不要从 v1.25 直接跨多个大版本升级。**

### 14.3 组件高可用与工作负载多副本

“至少 3 副本”按组件角色实施，**无状态服务统一 3 副本，有状态服务按 quorum / leader 机制部署**，不把不同角色机械复制成三个相同实例。

| 组件类别 | 目标形态 |
|---|---|
| 无状态服务（API / Worker / 前端） | ≥3 副本，跨节点反亲和或拓扑分布；配置 PodDisruptionBudget 与资源 requests/limits |
| PostgreSQL | Patroni 3 节点（1 leader + 2 副本），配合 etcd 或 Kubernetes DCS，验证主从切换与数据一致性 |
| etcd | 3 成员，跨节点分布，定期快照与恢复演练 |
| MinIO | 至少 4 节点纠删码，替代当前单机 docker-compose 形态 |
| OpenSearch | 3 个 master-eligible 节点；data / coordinating 角色按数据量独立扩容 |
| Doris | 3 个 FE + 3 个 BE，验证 FE Leader 切换与 BE 故障重建 |
| DataHub | GMS / MCE / 前端等无状态组件多副本；底层 OpenSearch、元数据库同步高可用 |
| Trino / Kyuubi | Trino 采用协调器主备或故障切换 + ≥3 worker；Kyuubi ≥3 实例并通过统一入口负载均衡 |
| 调度与任务 | DolphinScheduler 从 standalone 迁往集群模式；任务失败可重调度，避免 Master 单点导致全部任务停摆 |

**必须先解决存储单点**：当前大量 PVC 使用 `local-path`，PV 与节点绑定，节点故障后无法在其他节点重新挂载。HA 阶段应替换为 Longhorn、Rook-Ceph 或等效共享/分布式存储，并完成数据迁移与恢复演练。

**验收门槛**：下线任意 1 台节点后核心查询、调度、血缘服务持续可用；PDB 不被非计划中断击穿；副本跨节点分布；有状态服务完成至少一次主从切换和存储恢复演练。

### 14.4 生产安全基线

安全改造与 HA 同步规划，避免“先上线、后补安全”造成返工。

| 层面 | 关键工作 |
|---|---|
| 身份与授权 | 统一 OIDC / LDAP；RBAC 最小权限；ServiceAccount token 按需挂载；临时提权与高敏操作审计 |
| 工作负载隔离 | 启用 Pod Security Admission（baseline / restricted 分级）；NetworkPolicy 默认拒绝、按调用链放行；Seccomp、禁止特权与 root 容器 |
| 数据与传输 | Secret 静态加密（KMS），凭据逐步迁入 Vault 或等价密钥管理；管理面、数据面全 TLS，内部服务按需 mTLS；证书自动轮换 |
| 镜像供应链 | 私有仓库准入门禁；镜像签名与验签（如 cosign）；镜像漏洞扫描；禁止 `latest`，固定版本与 digest |
| 审计与检测 | API Server 审计日志集中留存；关键命名空间运行时检测（如 Falco）；告警接入现有监控栈 |
| 主机与节点 | 按 CIS Benchmark 加固，SSH、内核参数、SELinux / AppArmor、时间同步与磁盘安全纳入基线 |
| 验收门槛 | kube-bench 高危项清零；未授权跨命名空间访问被拒；默认拒绝策略下业务调用正常；审计日志可回答“谁、在什么时间、对什么对象做了什么” |

### 14.5 增加 Hudi 湖仓能力

在现有 **Iceberg** 基础上并行引入 **Hudi**，形成双表格式能力，而不是替换 Iceberg。

1. **兼容矩阵先行**：Hudi 与当前 Spark 3.5、Trino、SeaTunnel / Flink 的版本组合以联调结果为准，先验证读写兼容再固定版本。
2. **写入链路**：基于 Spark 完成 Hudi COW（适合批量更新）与 MOR（适合近实时变更）两种表类型；覆盖 upsert 主键去重、分区策略、compaction、clean 与小文件治理。
3. **查询链路**：Trino Hudi Connector 完成只读验证；SeaTunnel 或 Flink 至少打通一条写链路，为后续 CDC 入湖预留路径。
4. **元数据并存**：明确 Hudi 的 catalog / Hive Sync 方案，与现有 Iceberg REST Catalog 共存；避免同一份数据双写造成口径不一致。
5. **验收门槛**：同一份 PostgreSQL 源数据成功写入 Hudi；主键 upsert 不重复；MOR 表 compaction 后查询结果正确；Trino 可读；SeaTunnel / Flink 至少一条写入链路验证通过。

### 14.6 建议推进顺序

1. **硬件、网络与存储**：3 × 16C/64G、VIP / 负载均衡、共享或分布式存储，先消除单点基础。
2. **Kubernetes 升级与控制面 HA**：在新基座上部署官方当前稳定版，3 控制面 + etcd quorum，完成备份恢复与故障切换演练。
3. **工作负载多副本**：按组件角色扩至 3 副本，落地 PDB、反亲和与资源配额，替换 `local-path`。
4. **生产安全基线**：RBAC、PSA、NetworkPolicy、审计、TLS、镜像扫描与验签。
5. **Hudi 能力**：COW → MOR → 查询链路 → 与 Iceberg 共存，逐步接入现有数仓流程。

---

## 附录

### A. 目录结构

```
dataphin-on-k8s/
├── README.md                    # 本文（总方案 + 避坑知识库）
├── CONTRIBUTING.md              # 贡献指南（文档约定 / Issue 必备信息）
├── LICENSE                      # MIT
├── .github/                     # Issue 模板（强制填环境信息）、PR 模板、文档自检 CI
├── docs/                        # 深入专题
│   ├── 电商数仓四层建模设计.md      #   ★ 建模设计：四层表结构 / 粒度 / 口径 / SQL
│   ├── 数仓实施全记录.md           #   施工日志：入湖配置 / 跑数 / 实跑验证
│   ├── DS工作流配置.md            #   DolphinScheduler 13 节点配置
│   ├── DS授权与凭证.md            #   RBAC 与数据源凭证
│   └── 存储选型-Hudi评估.md        #   为什么没选 Hudi
├── tutorials/                   # 15 篇组件分册（00 集群底座 ~ 14 监控）
├── manifests/                   # 可直接 apply 的清单（全部 kubectl 导出 + 清理 + dry-run 校验）
│   ├── README.md                #   apply 顺序 / Helm values 用法 / 三条必读约束
│   ├── 00-namespaces.yaml       #   13 个组件命名空间
│   ├── base/                    #   集群底座：local-path / metrics-server / ingress-nginx
│   ├── 01-minio.yaml ~ 11-dolphinscheduler.yaml   # 手写组件的完整清单
│   ├── helm-values/             #   6 个 Helm chart 的实际 values（Trino/DataHub/APISIX/监控/Spark）
│   ├── sql/                     #   13 个跑数 SQL（5 ODS + DWD + 3 DWS + 4 ADS）
│   ├── dw-jobs.yaml             #   8 条 CronJob（默认 suspend）
│   └── ds-rbac.yaml / ds-configmap-rbac.yaml      # DS 两处授权
├── scripts/                     # 运维脚本与补丁（巡检/调度/启停/RBAC 修复）
│   ├── preflight-check.sh       #   一键巡检
│   ├── dump-cluster-state.sh    #   导出环境快照
│   ├── patch-scheduling.sh      #   nodeSelector 固化与回滚
│   ├── scale-datahub.sh         #   DataHub 启停（省内存）
│   ├── fix-ds-jvm.sh            #   DS 假过载修复
│   ├── fix-ds-rbac.sh           #   DS 两处权限修复
│   ├── trino-maintenance.sh     #   Trino 查询历史 / 堆释放
│   ├── check-images.sh          #   发布前图片自检（路径/大小写/SVG 外链）
│   ├── check-links.py           #   站内链接与锚点自检
│   └── registries/              #   镜像仓库配置原文（containerd certs.d / docker daemon.json）
├── screenshots/                 # 实测截图（13 张，全部被文档引用）
└── assets/                      # 架构图（SVG）+ 社交预览图
```

### B. 学习路线

| 顺序 | 教程 | 产出 |
|---|---|---|
| 0 | [集群底座](tutorials/00-cluster-baseline.md) | StorageClass / metrics-server / Harbor |
| 1-2 | MinIO、PostgreSQL | 存储与元数据库 |
| 3-4 | Kafka、Iceberg | 目录服务 |
| 5-6 | SeaTunnel、Flink | 集成与流计算 |
| 7-9 | Spark、Trino、Kyuubi | 计算与查询 |
| 10-11 | Doris、DolphinScheduler | OLAP 与调度 |
| 12-14 | DataHub、APISIX、Prometheus | 治理、服务、监控 |

### C. 环境与安全声明

- 本文出现的 IP（`192.168.x.x`）、Harbor 地址、示例密码均为**本地内网学习环境**的真实值，仅供复现参考，**请勿用于生产**；
- 生产环境应：换独立域名 + 正式证书、密码入 Secret/密钥管理、开启 TLS、按最小权限配置 RBAC。

### D. 参考与致谢

**特别感谢 韩先超老师（51CTO 学院 Kubernetes 架构师）**：本项目的 K8s 集群搭建方法、节点初始化顺序，以及"先量水位 → 再看 events → 最后翻日志"的排障习惯，都来自他的课程。第 4.1~4.5 节基本是那份课程的学习笔记，后续所有组件的排障也都沿用了同一套顺序。

技术文档：

- Kubernetes: https://kubernetes.io/docs/
- Apache Iceberg: https://iceberg.apache.org/docs/latest/
- Trino: https://trino.io/docs/current/
- DolphinScheduler: https://dolphinscheduler.apache.org/
- DataHub: https://docs.datahub.com/
- SeaTunnel: https://seatunnel.apache.org/

---

## 如果这个项目帮到了你

这套环境是**真金白银用三台虚拟机、几十次 OOM 和一堆 `ImagePullBackOff` 换来的**。如果它帮你少踩了一个坑：

- ⭐ 点个 **Star**，让更多人看到这份实测记录；
- 🐛 遇到没记到的报错，开个 [Issue](../../issues)（请带上 `kubectl get nodes`、`kubectl top node` 和那段日志）；
- 🔧 有更好的做法，直接提 PR —— 尤其是别的环境里更优的组件选型、更省的资源配比。

<p align="center"><sub>本项目为个人学习实践记录，所有组件均来自开源社区，遵循 MIT 协议。</sub></p>
