# 教程12：DataHub 元数据与血缘

> 前置条件：教程 01~11 已完成；本教程是数据栈「元数据与资产层」的收官——把前面所有系统的表结构、Owner、血缘收进一张"数据地图"。
> 本教程链路：**datahub CLI(集群内临时 Pod) → Trino(iceberg.demo) → datahub-rest → GMS(v1.9.0) → OpenSearch/MySQL/Kafka(prerequisites) → 浏览器 UI(NodePort 30745) 搜索/血缘**。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。所有镜像走内网 Harbor，**未直连外网 registry**。

## 一、学习目标

1. 理解 DataHub 的定位：元数据平台/数据地图（找数、看数、评估改动影响），与 Atlas/Amundsen 的分工；
2. 搞清两条**关键事实**：① 官方 chart 的 GitHub repo 实测无法拉取（被墙），本环境改用**本地 chart tgz**（`datahub-1.1.13.tgz` + `datahub-prerequisites-0.3.1.tgz`）；② **DataHub v1.9.0 拒绝 Elasticsearch 7.x 作为搜索后端**（启动即抛 `A 7.x search-engine version is not supported`），必须改用 **OpenSearch 2.19.5**——这是把 prerequisites 从默认的 ES 换成 OpenSearch 的根因；
3. 掌握 release 命名的坑：主 chart 默认连 `prerequisites-mysql`/`prerequisites-kafka`，**prerequisites 的 release 名必须叫 `prerequisites`**，否则 system-update Job 等 TCP 超时、pre-install 失败；
4. 镜像全部经 daocloud/华为 swr 通道拉取后 tag/push 到 Harbor（acryldata 4 个核心镜像 + opensearch + bitnamilegacy kafka/mysql + busybox）；
5. 用压缩资源（OpenSearch 512m 堆/Kafka 1Gi/MySQL 1Gi/GMS 2Gi limits）在两个 worker 上跑通全家桶（稳态约 3.6Gi 内存）；
6. 在集群内起临时 Pod 跑 acryl-datahub CLI，**实测采集 Trino `iceberg.demo.spark_orders`**（25 events、2 tables），UI/API 搜索验证；
7. 用 SDK 实测"资产化"三件套：加 Owner、加 Tag、写描述；用 PatchBuilder 实测**表级血缘上报**（spark_orders → spark_orders_agg）并验证 lineage API；
8. 掌握本环境 9 个高频坑（ES7 不兼容、release 命名、serviceMonitor nil pointer、dockerRegistry 键、trino username 401、recipe 无 catalog 字段、token 从会话 cookie 提取等）。

## 二、DataHub 是什么：一句话定位

DataHub 是**元数据平台/数据地图**：自动抓取各系统（Iceberg、Trino、Spark、MySQL、Doris、BI 看板）的表结构、负责人、分区信息，并还原"上游表 → 作业 → 下游表"的**血缘链路**。类 Dataphin 方案里"找数、看数、评估改动影响"全靠它——改一张上游表前，先在 DataHub 上看下游有多少张表受影响。

三个关键定位，用后端类比翻译：

- **Entity / Dataset**：一张表就是一个 Dataset 实体（URN 形如 `urn:li:dataset:(urn:li:dataPlatform:trino,iceberg.demo.spark_orders,PROD)`），挂 schema、Owner、Tag、文档。类比：一条带完整元信息行的资产目录记录，URN 是它的主键；
- **Ingestion（采集）**：用 recipe（YAML 配置）连源系统抓元数据，按声明式配置定时或手动跑。类比：一个"扫描器 worker"，recipe 就是它的任务参数文件；
- **Lineage（血缘）**：表级/字段级上下游关系图，来自采集推断或作业上报（OpenLineage/Spark listener）。类比：调度系统里的依赖边，但它描述的是**数据**的流动而不是任务的先后。

在大栈中的位置：教程 01~11 打通了"存数（PG/Iceberg）→ 写数（Spark/SeaTunnel）→ 查数（Trino/Kyuubi/Doris）→ 调度（DolphinScheduler）"，**DataHub 负责让这些系统里的数据"可发现、可理解、可评估改动影响"**——它是数据栈的资产门户。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| Entity / Dataset | 一张表/一个 Topic/一个 Dashboard 都是实体，URN 唯一标识 | 全局资产表的一行（URN=主键） |
| GMS | 元数据服务本体（General Metadata Service），所有读写都经它 | 资产目录的 API 网关 + 服务层（RESTLI + GraphQL） |
| Ingestion / Recipe | 采集任务；recipe 是 YAML 配置（source + sink） | 采集器的任务参数文件 |
| MCE / MAE | 元数据变更事件/消费事件，经 Kafka 异步进入索引 | CDC 的 binlog → 消费者 → 搜索引擎 |
| Aspects | 实体属性的分片（schema、ownership、tags 各是一个 aspect） | 宽表按列族拆分，独立读写 |
| Lineage | 表级/字段级上下游关系（`UpstreamLineage` aspect） | 数据依赖图（DAG）的边 |
| OpenSearch | 搜索后端，承载"搜索/筛选/聚合"（v1.9.0 不再支持 ES 7.x） | 搜索引擎中间件（对 GMS 而言是又一个存储） |
| MySQL | 元数据主存储（图谱真相源之一 + 用户/权限） | 业务主库 |
| Access Token | CLI/REST 调 GMS 的 Bearer Token（UI 右上角生成） | API 网关的 personal access token |

> **本篇的形态**：prerequisites（OpenSearch 单节点 + Kafka 单节点 KRaft + MySQL 单实例）+ 主 chart（GMS + frontend + actions，mae/mce 消费已并入 GMS）+ system-update 初始化 Job。Neo4j 图服务禁用，血缘用 GMS 后端（`global.graphservice_implementations="gms"`）——这是本集群容量下最省资源、又保持完整功能的学习版。

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | 3 节点 amd64，containerd 1.6.33，StorageClass local-path |
| DataHub chart | **datahub-1.1.13** | 本地 tgz `/opt/charts/datahub/datahub-1.1.13.tgz`（GitHub 直连被墙，经 ghproxy.net 下载后上传 master） |
| prerequisites chart | **datahub-prerequisites-0.3.1** | 本地 tgz `/opt/charts/datahub/datahub-prerequisites-0.3.1.tgz` |
| DataHub | **v1.9.0** | 镜像 `harbor:443/acryldata/datahub-{gms,frontend-react,actions,upgrade}:v1.9.0` |
| 搜索后端 | **OpenSearch 2.19.5** | `harbor:443/hub/opensearch:2.19.5`，单节点，堆 512m；**ES 7.17.3 被 v1.9.0 拒绝**（踩坑 1） |
| Kafka | 3.6.1（KRaft） | `harbor:443/bitnamilegacy/kafka:3.6.1-debian-12-r12`，无外部 ZK |
| MySQL | 8.0.40 | `harbor:443/bitnamilegacy/mysql:8.0.40-debian-12-r5`，库 `datahub` |
| Neo4j | 未部署 | `--set neo4j.enabled=false` + `global.graphservice_implementations="gms"` |
| datahub CLI | acryl-datahub 1.9.0+docker | 临时 Pod `datahub-cli`（datahub-ingestion 镜像自带，含 trino 插件） |
| 默认账号 | `datahub` / `datahub` | 实测 `POST /logIn` 返回 200 |
| UI 端口 | NodePort **30745** | `http://192.168.40.180:30745`（9002 容器端口） |
| GMS 端口 | 8080（集群内） | Service `dh-datahub-gms` |

## 五、Step 0：前置检查

```bash
# 1. chart 包在 master 本地（经 ghproxy.net 下载，GitHub 直连被墙）
ls -lh /opt/charts/datahub/
# datahub-1.1.13.tgz  datahub-prerequisites-0.3.1.tgz

# 2. 渲染反查镜像清单（比手抄可靠）
helm template prereq /opt/charts/datahub/datahub-prerequisites-0.3.1.tgz -n datahub \
  --set elasticsearch.enabled=false --set kafka.enabled=true --set mysql.enabled=true \
  --set opensearch.enabled=true --set opensearch3.enabled=false \
  --set opensearch.securityconfig.enabled=false --set opensearch.serviceMonitor.enabled=false \
  --set opensearch3.securityconfig.enabled=false --set opensearch3.serviceMonitor.enabled=false \
  | grep "image:" | sort -u
# 实测：harbor:443/bitnamilegacy/kafka:3.6.1-debian-12-r12（global.imageRegistry 生效）
#       harbor:443/bitnamilegacy/mysql:8.0.40-debian-12-r5
#       opensearchproject/opensearch:2.19.5 / busybox:latest（这两个子 chart 不认 global.imageRegistry，见踩坑 5）

helm template dh /opt/charts/datahub/datahub-1.1.13.tgz -n datahub \
  --set global.imageRegistry=harbor:443 --set global.datahub.version=v1.9.0 | grep "image:" | sort -u
# 实测：harbor:443/acryldata/datahub-{actions,frontend-react,gms,upgrade}:v1.9.0
# （mae/mce 消费自 v0.9 起并入 GMS，chart 1.1.13 默认不部署独立消费者 Pod）

# 3. worker 内存水位（doris/trino/kyuubi/监控已占用，DataHub 必须压缩）
kubectl top nodes
# 实测开跑前：node1 ~5.8Gi / node2 ~6.9Gi 已用；9.58Gi 可分配
```

## 六、Step 1：镜像入库

逐个从加速通道拉取、tag、push 到 Harbor（约 15 分钟，大头是 ingestion 3.74GB，可跳过）：

```bash
# acryldata 四个核心镜像（daocloud 通道实测可用）
for img in datahub-gms:v1.9.0 datahub-frontend-react:v1.9.0 datahub-actions:v1.9.0 datahub-upgrade:v1.9.0; do
  docker pull docker.m.daocloud.io/acryldata/$img
  docker tag docker.m.daocloud.io/acryldata/$img harbor:443/acryldata/$img
  docker push harbor:443/acryldata/$img
done

# OpenSearch（daocloud 不镜像 docker.elastic.co，ES 走华为 swr；OpenSearch 是 docker.io 仓库走 daocloud）
docker pull docker.m.daocloud.io/opensearchproject/opensearch:2.19.5
docker tag docker.m.daocloud.io/opensearchproject/opensearch:2.19.5 harbor:443/hub/opensearch:2.19.5
docker push harbor:443/hub/opensearch:2.19.5

# bitnamilegacy kafka/mysql + busybox（opensearch 子 chart 的 init 容器用）
docker pull docker.m.daocloud.io/bitnamilegacy/kafka:3.6.1-debian-12-r12
docker tag docker.m.daocloud.io/bitnamilegacy/kafka:3.6.1-debian-12-r12 harbor:443/bitnamilegacy/kafka:3.6.1-debian-12-r12
docker push harbor:443/bitnamilegacy/kafka:3.6.1-debian-12-r12
# mysql:8.0.40-debian-12-r5 / busybox:latest 同理（busybox 推 harbor:443/hub/busybox:latest）
```

> Harbor 需提前建项目：`acryldata`、`bitnamilegacy`（API：`POST /api/v2.0/projects`，public）。`hub` 项目已存在。
> **注意**：`datahub-elasticsearch-setup/mysql-setup/postgres-setup/kafka-setup` 镜像在 chart 1.1.13 **不再需要**（setup 逻辑并入 system-update Job 渲染清单里没有它们），不必入库。

## 七、Step 2：部署 prerequisites（OpenSearch + Kafka + MySQL）

前置：命名空间与 MySQL 密码 secret（主 chart 的 GMS 从 `mysql-secrets` 读 root 密码）：

```bash
kubectl create namespace datahub
kubectl -n datahub create secret generic mysql-secrets \
  --from-literal=mysql-root-password=datahub123 \
  --from-literal=mysql-replication-password=datahub123 \
  --from-literal=mysql-password=datahub123
```

安装（**release 名必须是 `prerequisites`**，见踩坑 2）：

```bash
helm install prerequisites /opt/charts/datahub/datahub-prerequisites-0.3.1.tgz -n datahub \
  --set elasticsearch.enabled=false \
  --set kafka.enabled=true --set mysql.enabled=true --set neo4j.enabled=false \
  --set opensearch.enabled=true --set opensearch3.enabled=false \
  --set opensearch.securityconfig.enabled=false --set opensearch3.securityconfig.enabled=false \
  --set opensearch.serviceMonitor.enabled=false --set opensearch3.serviceMonitor.enabled=false \
  --set global.imageRegistry=harbor:443 \
  --set opensearch.global.dockerRegistry="harbor:443/" \
  --set opensearch.image.repository=hub/opensearch \
  --set opensearch.persistence.image=hub/busybox --set opensearch.sysctlInit.image=hub/busybox \
  --set opensearch.opensearchJavaOpts="-Xms512m -Xmx512m" \
  --set opensearch.resources.requests.cpu=250m --set opensearch.resources.requests.memory=1Gi \
  --set opensearch.resources.limits.cpu=1000m --set opensearch.resources.limits.memory=1536Mi \
  --set mysql.primary.resources.limits.memory=1Gi --set mysql.primary.resources.limits.cpu=500m \
  --set kafka.controller.resources.requests.memory=512Mi --set kafka.controller.resources.limits.memory=1Gi \
  --set kafka.controller.resources.requests.cpu=250m --set kafka.controller.resources.limits.cpu=500m
```

逐项解释（为什么这么写）：

| 参数 | 值 | 原因（实测） |
|---|---|---|
| release 名 | `prerequisites` | 主 chart 默认连 `prerequisites-mysql:3306` / `prerequisites-kafka:9092`；release 叫别的名字服务名对不上，system-update Job 等 TCP 超时（踩坑 2） |
| `elasticsearch.enabled=false` + `opensearch.enabled=true` | — | **DataHub v1.9.0 明确拒绝 ES 7.x**（`A 7.x search-engine version is not supported`），只能用 OpenSearch 2+ 或 ES 8+（踩坑 1） |
| 4 个 `--set *.securityconfig/serviceMonitor.enabled=false` | — | opensearch 子 chart 模板在禁用分支下取 nil pointer，不 set 会渲染报错（踩坑 3） |
| `opensearch.global.dockerRegistry="harbor:443/"` | — | opensearch 子 chart **不读 global.imageRegistry**，它用自己的 `global.dockerRegistry` 键拼镜像前缀；主容器和 init 容器（busybox）都靠它（踩坑 5） |
| `opensearch.image.repository=hub/opensearch` | — | Harbor 项目名不能带点，`opensearchproject` 可用但为了统一放 hub；busybox 同理放 `hub/busybox` |
| `opensearchJavaOpts -Xms512m -Xmx512m` | — | 单节点学习版默认堆约 1g；实测稳态 903Mi，512m 堆 + 1536Mi limit 够用 |
| kafka/mysql 资源压缩 | 1Gi limits | bitnami 默认 mysql limit 2Gi；压缩后稳态 391Mi/414Mi |

等待就绪（约 3~5 分钟）：

```bash
kubectl -n datahub get pods
# opensearch-cluster-master-0        1/1  Running
# prerequisites-kafka-controller-0   1/1  Running（启动时可能重启 1 次，KRaft 选主，正常）
# prerequisites-mysql-0              1/1  Running

# 验证 OpenSearch
kubectl -n datahub exec opensearch-cluster-master-0 -- curl -s localhost:9200 | grep tagline
# "tagline" : "The OpenSearch Project: https://opensearch.org/"
```

## 八、Step 3：部署 DataHub 主 chart

`datahub-auth-secrets`（JWT 签名密钥等）由 chart 的 pre-install hook 自动创建，无需手工准备。安装：

```bash
helm install dh /opt/charts/datahub/datahub-1.1.13.tgz -n datahub \
  --set global.imageRegistry=harbor:443 \
  --set global.datahub.version=v1.9.0 \
  --set global.graphservice_implementations="gms" \
  --set datahub-frontend.service.type=NodePort
```

说明：

| 参数 | 值 | 原因（实测） |
|---|---|---|
| `global.elasticsearch.host` | 不覆盖 | 默认就是 `opensearch-cluster-master:9200`，与 prerequisites release 名对应；如果 Step 2 用了 ES，要显式改 `elasticsearch-master` |
| `global.graphservice_implementations="gms"` | — | 禁用 Neo4j 后，图查询走 GMS 内置实现 |
| `datahub-frontend.service.type=NodePort` | — | 默认 LoadBalancer 在裸金属集群无 LB 会一直 Pending；chart 自动分配 NodePort（实测 30745） |

安装过程（实测时间线，约 6 分钟）：

```bash
kubectl -n datahub get pods
# dh-system-update-67xx9         先跑 pre-install hook（SQL 建表 + OpenSearch 建索引，约 5 分钟，Spring Boot 日志）
# dh-system-update-nonblk-j2jdt  非阻塞系统更新（post-install）
# dh-datahub-gms-54fdd47689-5b44l        1/1  Running（稳态 1190Mi）
# dh-datahub-frontend-66cb99f5fc-dzsnx   1/1  Running（稳态 462Mi）
# dh-acryl-datahub-actions-55466fb5f6-... 1/1 Running（稳态 168Mi）
helm -n datahub list
# dh             datahub  1  deployed  datahub-1.1.13  v1.9.0
# prerequisites  datahub  5  deployed  datahub-prerequisites-0.3.1
```

> **Job 说明**：`dh-system-update` 是阻塞式初始化（建 MySQL 库表 + OpenSearch 索引模板），它失败 helm install 会整体失败；`dh-system-update-nonblk` 是非阻塞后台更新。两个 Completed 是最终正常态。

## 九、Step 4：验证 UI 与登录

```bash
kubectl -n datahub get svc dh-datahub-frontend
# dh-datahub-frontend  NodePort  10.111.46.166  <none>  9002:30745/TCP,...

curl -s -o /dev/null -w 'ui=%{http_code} size=%{size_download}\n' http://192.168.40.180:30745
# 实测：ui=200 size=2074

curl -s http://192.168.40.180:30745/health
# 实测：GOOD（frontend 活性检查）

# API 登录（v1.9 的登录端点是 /logIn，不是老版本 /authenticate）
curl -s -i -X POST http://192.168.40.180:30745/logIn \
  -H "Content-Type: application/json" \
  -d '{"username":"datahub","password":"datahub"}' | head -3
# 实测：HTTP/1.1 200 OK + Set-Cookie: PLAY_SESSION=...(内含 JWT token)
```

浏览器打开 `http://192.168.40.180:30745`，用 `datahub / datahub` 登录即可进入数据地图首页。

## 十、Step 5：采集 Trino 元数据（核心）

### 5.1 集群内起临时 CLI Pod

datahub CLI 要连集群内 svc（trino + gms），最省事的做法是用 ingestion 镜像起个临时 Pod（该镜像自带 acryl-datahub 1.9.0 与全部 source 插件，首次拉镜像 3.74GB 约 3 分钟）：

```bash
kubectl -n datahub run datahub-cli --image=harbor:443/acryldata/datahub-ingestion:v1.9.0 \
  --restart=Never --command -- sleep infinity
kubectl -n datahub exec datahub-cli -- datahub --version
# acryl-datahub, version 1.9.0+docker
```

### 5.2 生成 Access Token

UI 登录后右上角 Settings → Access Tokens → Generate Personal Token。**API 实测路径**：`POST /logIn` 返回的 `PLAY_SESSION` cookie 里就内嵌了 JWT（type=PERSONAL），解码即得，等价于 UI 生成的 token：

```bash
PS=$(curl -s -i -X POST http://192.168.40.180:30745/logIn -H "Content-Type: application/json" \
  -d '{"username":"datahub","password":"datahub"}' | grep -o 'PLAY_SESSION=[^;]*' | sed 's/PLAY_SESSION=//')
# 取 cookie payload 的 data.token 字段即为 Bearer token（长度 308）
```

> 注意：token 写入文件/传参时**不要带 CR/LF**，GMS 对 `Bearer <token>\r` 会返回 401（踩坑 7）。

### 5.3 写采集 recipe 并执行

保存为 `/tmp/trino-recipe.yml`：

```yaml
source:
  type: trino
  config:
    host_port: "trino.trino.svc.cluster.local:8080"
    username: datahub            # 必填！缺了 Trino 返回 401（踩坑 6）
    database: iceberg            # 语义是 trino catalog，不是库
    schema_pattern:
      allow: ["demo"]            # 只采 demo schema
sink:
  type: datahub-rest
  config:
    server: "http://dh-datahub-gms:8080"
    token: "<上一步的 JWT>"
```

下发并执行：

```bash
kubectl -n datahub cp /tmp/trino-recipe.yml datahub-cli:/tmp/trino-recipe.yml
kubectl -n datahub exec datahub-cli -- datahub ingest -c /tmp/trino-recipe.yml
```

实测输出关键行：

```
'Sink (datahub-rest) report':
 'total_records_written': 2,
 'gms_version': 'v1.9.0',
 'events_produced': 25,
 'tables_scanned': 2,
# Pipeline finished ... produced 2 events?（源报告）25 events 入 GMS，无 failures
```

### 5.4 验证元数据入库（API + UI 双路径）

GraphQL 搜索（从 CLI Pod 里带 token 调 GMS）：

```bash
# searchAcrossEntities 搜索 "spark_orders"
# 实测返回：total=2
#   urn:li:dataset:(urn:li:dataPlatform:trino,iceberg.demo.spark_orders,PROD)
#   urn:li:dataset:(urn:li:dataPlatform:iceberg,demo.spark_orders,PROD)   ← connector lineage 双平台实体
# 全量 "*" 搜索：total=4（spark_orders/t_probe 各有 trino + iceberg 两个平台实体）

# 查 spark_orders schema
# 实测：fields = id(NUMBER) / user_id(NUMBER) / amount(NUMBER) / dt(DATE)
```

浏览器验证：搜索框输入 `spark_orders` → 命中 2 条 → 进详情页可见字段列表、平台（trino/iceberg）、Environment=PROD。

## 十一、Step 6：资产化与血缘（实测）

### 6.1 资产化三件套（Owner / Tag / 描述）

在 CLI Pod 里用 SDK（等价于 UI 手工操作，可脚本化）：

```python
# /tmp/enrich.py
import os
from datahub.emitter.mce_builder import make_dataset_urn, make_tag_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.metadata.schema_classes import (
    OwnershipClass, OwnerClass, OwnershipTypeClass, GlobalTagsClass,
    TagAssociationClass, DatasetPropertiesClass)
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph

urn = make_dataset_urn(platform="trino", name="iceberg.demo.spark_orders", env="PROD")
g = DataHubGraph(DatahubClientConfig(server="http://dh-datahub-gms:8080",
                                     token=os.environ["TOKEN"]))
g.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=OwnershipClass(
    owners=[OwnerClass(owner="urn:li:corpuser:datahub", type=OwnershipTypeClass.DATAOWNER)])))
g.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=GlobalTagsClass(
    tags=[TagAssociationClass(tag=make_tag_urn("Core"))])))
g.emit(MetadataChangeProposalWrapper(entityUrn=urn, aspect=DatasetPropertiesClass(
    customProperties={}, description="Spark 写入 Iceberg 的订单事实表（教程12采集）")))
print("EMIT_OK")
```

```bash
kubectl -n datahub cp /tmp/enrich.py datahub-cli:/tmp/enrich.py
kubectl -n datahub exec datahub-cli -- env TOKEN=<jwt> python /tmp/enrich.py
# 实测：EMIT_OK；回查 GraphQL：owners=[urn:li:corpuser:datahub], tags=[urn:li:tag:Core], description=...
```

### 6.2 表级血缘：CTAS + 上报 + 验证

先在 Trino 里真实建一张下游表（对应"作业产出下游表"的场景）：

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --catalog iceberg --schema demo \
  --execute "CREATE TABLE IF NOT EXISTS spark_orders_agg AS \
             SELECT user_id, count(*) cnt, sum(amount) total_amt FROM spark_orders GROUP BY user_id"
# 实测建表成功，SELECT count(*) 返回 100（1000 行订单按 user_id 聚合成 100 个用户）
```

用 PatchBuilder 上报血缘（等价于 OpenLineage 自动上报的最终效果）：

```python
# /tmp/lineage.py
import os
from datahub.emitter.mce_builder import make_dataset_urn
from datahub.specific.dataset import DatasetPatchBuilder
from datahub.metadata.schema_classes import UpstreamClass, DatasetLineageTypeClass
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph

up = make_dataset_urn(platform="trino", name="iceberg.demo.spark_orders", env="PROD")
down = make_dataset_urn(platform="trino", name="iceberg.demo.spark_orders_agg", env="PROD")
g = DataHubGraph(DatahubClientConfig(server="http://dh-datahub-gms:8080",
                                     token=os.environ["TOKEN"]))
pb = DatasetPatchBuilder(down)
pb.add_upstream_lineage(UpstreamClass(dataset=up, type=DatasetLineageTypeClass.TRANSFORMED))
for mcp in pb.build():
    g.emit(mcp)
print("LINEAGE_OK")
```

验证血缘图（GraphQL `lineage(direction: UPSTREAM)`）：

```bash
# 实测：spark_orders_agg 的 upstream lineage total=1，
# relationships=[{type: "DownstreamOf", entity: urn:...spark_orders,PROD}]
# UI 上打开 spark_orders_agg → Lineage 页签，可见 spark_orders → spark_orders_agg 的连线
```

> **进阶**：把血缘上报挂到 Spark/Trino 的 OpenLineage 集成，作业一跑血缘自动更新，无需手工 emit。自动采集可把 Step 5 的 recipe 挂到 DolphinScheduler 周期执行。

## 十二、全链路血缘落地：ods → dwd → dws → ads（2026-12-09 实测）

> 前一章的 `spark_orders → spark_orders_agg` 是手工 PatchBuilder 造出来的 demo。这一章把**真实数仓链路**（PG `platform.ecommerce.src_*` → `iceberg.ods.*` → `dwd` → `dws` → `ads`）落进 DataHub，并给出界面上的查找方法。

### 12.1 先回答：界面上能查血缘吗？

能，全程不需要写代码或调 API。中文界面下的固定路径是：

```
任意表实体页 → 顶部页签「数据血缘」→ 两种视图
   ├─ 浏览器（Browser）        ：以该表为中心的上下游拓扑图
   └─ 影响分析（Impact Analysis）：单看下游/上游，列表 + 多维筛选 + 分页（改表前评估影响面用这个）
```

配套能力（本篇实测均有）：

| 能力 | 位置 | 说明 |
|---|---|---|
| 按跳数展开 | 影响分析左侧「Degree of Dependencies」1 / 2 / 3+ | 浏览器视图点节点上的 `+` 也能逐层展开 |
| 多维筛选 | 影响分析左侧筛选面板：Type / Platform / Sub Type / Container / Environment | 图里节点多时先按平台收窄 |
| 时间范围 | 血缘页顶部「全部时间」 | 只看某次跑数之后产生的血缘 |
| 列级血缘 | 影响分析顶部「列级血缘」开关；浏览器视图点节点卡片底部「列 N」 | 需要采集时写入 fineGrainedLineages |
| 分享 | 直接复制地址栏 URL | 血缘视图状态（筛选/层级/跳数）都在 URL 里 |
| 导出 | 左侧竖排图标栏的下载/相机图标 | 导图或截图 |

> 首次进入血缘页会弹一个「数据血缘图谱」的引导浮层，点右上角 `×` 关掉即可，不是报错。

### 12.2 血缘从哪来：DataHub 不会自己算

DataHub 只是「存 + 展示」，血缘必须由采集侧喂进来，共三条路：

| 来源 | 谁擅长 | 本次是否使用 |
|---|---|---|
| connector lineage（`trino` source） | Trino 表 ↔ Iceberg 物理表的 **sibling 映射**（同一张表的两个平台身份） | 用了，但**它不产出 SQL 血缘** |
| SQL 解析（`sql-queries` source，官方） | 一批 SQL 文本 → 表级 + 列级血缘、Query 实体、用量 | ✅ 主链路血缘靠它 |
| 作业框架上报（OpenLineage / PatchBuilder） | Spark/Flink/Trino 作业运行时自动上报 | 用于补 SeaTunnel 那一段 |

**实测踩坑（很重要）**：v1.9 的 `trino` source 写 `include_table_lineage: true` 或 `include_usage_stats: false` 会直接报

```
Failed to configure the source (trino): 2 validation errors for TrinoConfig
include_table_lineage  Extra inputs are not permitted [type=extra_forbidden]
include_usage_stats    Extra inputs are not permitted [type=extra_forbidden]
```

可用字段只有 `include_tables` / `include_view_lineage` / `include_column_lineage` / `include_table_location_lineage` / `ingest_lineage_to_connectors`。也就是说 **trino source 不读 `system.runtime.queries`**，指望它从 CTAS 历史里自动产出 ods→dwd 血缘是拿不到的（实测只写入了"表指向自己 iceberg 兄弟实体"的 1 条关系）。要 SQL 血缘就走 `sql-queries`。

### 12.3 四步采集（可复现）

前置：`datahub-cli` 临时 Pod（`harbor:443/acryldata/datahub-ingestion:v1.9.0`），token 取法与 5.2 节相同：

```bash
PS=$(curl -s -i -X POST http://192.168.40.180:30745/logIn -H "Content-Type: application/json" \
  -d '{"username":"datahub","password":"datahub"}' | grep -o 'PLAY_SESSION=[^;]*' | cut -d= -f2-)
# base64 解 JWT 第二段，取 data.token（长度 308），落盘后 tr -d "\r\n"
```

#### Step 1：采表结构（trino source，16 张表）

`working/datahub/trino-recipe-full.yml`：

```yaml
source:
  type: trino
  config:
    host_port: "trino.trino.svc.cluster.local:8080"
    username: datahub
    database: iceberg
    schema_pattern:
      allow: ["^ods$", "^dwd$", "^dws$", "^ads$", "^demo$"]
    include_tables: true
    include_view_lineage: true
    include_column_lineage: true
    profiling:
      enabled: false
sink:
  type: datahub-rest
  config:
    server: "http://dh-datahub-gms:8080"
    token: "${DATAHUB_TOKEN}"
```

```bash
kubectl -n datahub cp /tmp/trino-recipe-full.yml datahub-cli:/tmp/trino-recipe.yml
kubectl -n datahub exec datahub-cli -- env DATAHUB_TOKEN="$T" datahub ingest -c /tmp/trino-recipe.yml
# 实测：149 records / 16 datasets / 22 秒，无 failure
```

#### Step 2：采 PG 源表（postgres source，5 张 src_）

`working/datahub/pg-recipe.yml`：`host_port: pg-postgresql.postgresql.svc.cluster.local:5432`、`database: platform`、`username: platform`、`password: "plat@2026"`、`schema_pattern.allow: ["^ecommerce$"]`。

```bash
# 实测：33 records / 5 datasets（src_orders / src_order_items / src_customers / src_parts / src_geography）
```

#### Step 3：SQL 解析出主链路血缘（sql-queries source）

把 SQL 文件里的 `CREATE TABLE … AS SELECT` 抽成 JSONL（`working/datahub/make_query_jsonl.py`，每行一个 `{"query": "..."}`，只取 DWD/DWS/ADS 共 8 条）：

```bash
python make_query_jsonl.py        # -> dw-queries.jsonl，8 条
```

`working/datahub/sqlqueries-recipe.yml`：

```yaml
source:
  type: sql-queries
  config:
    platform: trino
    query_file: /tmp/dw-queries.jsonl
    default_db: iceberg
    override_dialect: trino
    use_schema_resolver: true     # 用库里已有 schemaMetadata 提升解析准确率
datahub_api:
  server: "http://dh-datahub-gms:8080"
  token: "${DATAHUB_TOKEN}"
sink:
  type: datahub-rest
  config:
    server: "http://dh-datahub-gms:8080"
    token: "${DATAHUB_TOKEN}"
```

```bash
kubectl -n datahub exec datahub-cli -- env DATAHUB_TOKEN="$T" datahub ingest -c /tmp/sqlqueries-recipe.yml
# 实测：34 events / 8 个 dataset 各写入 upstreamLineage + fineGrainedLineages
#       另生成 8 个 query 实体（queryProperties / querySubjects / dataPlatformInstance）
```

> `sql-queries` 的 usage 段不要写 `enabled:`，v1.9 的 BaseUsageConfig 没有该字段，同样报 `extra_forbidden`。

#### Step 4：补 ODS → PG 这最后一段

SeaTunnel 从 PG 读、写 Iceberg，**不经过 Trino**，SQL 解析拿不到这一段。用 SDK 直接 emit（`working/datahub/ods_upstream.py`，5 组映射按实际表名）：

```python
downstream = make_dataset_urn("trino", "iceberg.ods.%s" % ods, "PROD")
upstream   = make_dataset_urn("postgres", "platform.ecommerce.%s" % src, "PROD")
g.emit(MetadataChangeProposalWrapper(entityUrn=downstream,
       aspect=UpstreamLineageClass(upstreams=[
           UpstreamClass(dataset=upstream, type=DatasetLineageTypeClass.TRANSFORMED)])))
```

```bash
kubectl -n datahub exec datahub-cli -- env TOKEN="$T" python /tmp/ods_upstream.py   # 实测 5 条 OK
```

> 顺带把 Trino 的查询历史调大了（`config.properties` 加 `query.max-history=5000`，重启 coordinator）。trino source 虽然不用它，但排查"某段血缘为什么没解析出来"时可以直接查 `system.runtime.queries` 对照 SQL 原文。

采集完的账：**37 个 dataset**（trino 16 + iceberg 16 + postgres 5），主链路 `src_* → ods_* → dwd_order_detail → dws_* → ads_*` 全部连通。

### 12.4 界面查找教程（中文界面逐步）

#### 12.4.1 登录与首页

浏览器打开 `http://192.168.40.180:30745`，账号 `datahub` / `datahub`。首页顶部是全局搜索框（提示语「查找表、仪表板、人员等 (Ctrl+K)」），左侧是导航：首页 / 文档 / 治理 / 术语表 / 指标 / 市场 / 标签 / 数据域 / 结构化属性 / 管理（数据源、分析）/ 账户。

#### 12.4.2 全局搜索定位表

- 任意页面按 `Ctrl+K`（或点搜索框）输入表名，例如 `ods_orders`；
- 回车进入搜索结果页：本例实测命中 **10 条**（`ods_orders`、`ods_order_items`、`src_orders`、`src_order_items` …），因为同一张表在 trino / iceberg 两个平台各有一个身份，PG 源表又各有一条；
- 结果页顶部有筛选条：类型 / 平台 / 所有者 / 标签 / 源端最后修改时间，平台一排实测出现 `Trino`、`iceberg`、`PostgreSQL` 三个 chip，点一下就能只留一个平台；
- 搜不到时先确认拼写与采集范围：`*` 全量搜索共 37 个 dataset 就是本次采集的全集。

#### 12.4.3 实体页：8 个页签

点进任意表，页签从左到右固定为：**列 / 文档 / 数据血缘 / 查询 / 统计 / 质量 / 治理 / 事件**。

- 「列」看字段与类型（`dwd_order_detail` 24 列）；
- 「查询」看是哪些 SQL 语句产出了这张表（sql-queries 采集写入的 Query 实体，点进去能看完整 SQL 原文）；
- 「数据血缘」就是本篇要用的；
- 右侧信息栏显示「由以下内容组成」（平台身份 + 容器）与「同步时间/来源」，用于确认数据是否新鲜。

#### 12.4.4 「数据血缘」页布局

| 区域 | 内容 |
|---|---|
| 顶部左 | 「浏览器 / 影响分析」两个视图切换 |
| 顶部右 | `编辑`、`列级血缘`（影响分析视图）、`全部时间`（时间过滤）、`刷新`、`排序方式` |
| 左侧竖排图标栏 | 放大 / 缩小、层级与布局显示、刷新布局、筛选器、时间、导出、截图、更多 |
| 画布 | 节点卡片 + 有向连线，左上游、右下游 |
| 节点卡片 | 左上平台图标（trino/iceberg）、表名、`Table  iceberg > ods`、底部`列 N`；右上 `⋮` 可展开/聚焦 |

图默认 fit 到视口，字很小，**用鼠标滚轮放大 1~2 档**再看。卡片上的 `1st` / `2nd` 是跳数标记。

#### 12.4.5 实操一：从 ODS 看「这张表被谁用了」

1. 搜 `ods_orders` → 进实体 → 「数据血缘」；
2. 画面中心是 `ods_orders`，右侧一串下游：`dwd_order_detail`、`dws_customer_1d`、`dws_region_1d`、`dws_brand_1m`、4 张 `ads_*`（实测下游 8 个）；
3. 切到「影响分析」，左侧把 `Degree of Dependencies` 选 `1`，就只剩直接下游 `dwd_order_detail`；选 `2/3+` 再看间接影响；
4. 结论：**改 ODS 的字段口径，8 张下游表都要回归**。

#### 12.4.6 实操二：从 ADS 反查「这个指标是谁算的」

1. 搜 `ads_region_sales` → 「数据血缘」；
2. 左侧上游是 `dwd_order_detail`，再往左是 5 张 ODS（`ods_orders` / `ods_order_items` / `ods_customers` / `ods_parts` / `ods_geography`）；
3. 继续点 `ods_orders` 卡片的左上箭头，能看到最源头的 `postgres: platform.ecommerce.src_orders`；
4. 这条链就是血缘的价值：**一个 ADS 指标的原始出处，4 次点击内追到数据库表**。

#### 12.4.7 列级血缘

- 影响分析视图：点顶部「列级血缘」开关，图上的字段级映射会出现（本次 `fineGrainedLineages` 写入了 8 个 dataset）；
- 浏览器视图：鼠标悬停/点击节点卡片底部的 `列 N`，展开该表的字段，沿字段连线看 `dwd_order_detail.net_amount` 来自 `ods_order_items.extendedprice`、`discount`；
- 列级血缘比表级脆弱（依赖 SQL 解析器对函数的支持），解析不出的表达式会退化成表级，属正常。

#### 12.4.8 分享与复核

- 血缘视图状态全在 URL 里（`lineageView=explorer|impact`、`filter_degree…`、`is_lineage_mode`），直接复制地址栏发给同事即可还原同一视图；
- 想脚本化复核（CI/巡检）用 `working/datahub/check_lineage.py`，它登录 frontend 拿 token 后调 GraphQL `searchAcrossLineage`：

```bash
python check_lineage.py
# == 全库 dataset 共 37 个 ==
#   trino:iceberg.dwd.dwd_order_detail
#       <- upstream  : iceberg:ods.ods_customers ... trino:iceberg.ods.ods_parts
#       -> downstream: trino:iceberg.dws.dws_brand_1m ...
```

### 12.5 这一章的实测数据（对比验收）

| 检查项 | 实测值 |
|---|---|
| dataset 总数 | 37（trino 16 / iceberg 16 / postgres 5） |
| `dwd_order_detail` 上游 | 5 张 ODS（trino + iceberg 双身份各 5 条关系） |
| `ods_orders` 下游 | 8 张（1 张 DWD + 3 张 DWS + 4 张 ADS） |
| `ads_region_sales` 上游 | `dwd_order_detail` + 5 张 ODS |
| 列级血缘 | 8 个 dataset 有 `fineGrainedLineages` |
| Query 实体 | 8 个（可在「查询」页签看 SQL 原文） |

### 12.6 本章踩坑

| 现象 | 原因 | 处置 |
|---|---|---|
| trino recipe 报 `include_table_lineage / include_usage_stats extra_forbidden` | v1.9 的 TrinoConfig 没有这两个字段 | 删掉，改用 sql-queries source 出 SQL 血缘 |
| 血缘图里只有「表 → 自己的 iceberg 兄弟」，没有 ods→dwd | trino source 只做 connector 映射 | 走 `sql-queries` 解析 CTAS |
| 血缘图出现同名双节点（trino / iceberg 两个） | 同一张物理表的两个平台身份（sibling） | 正常；UI 一般合并展示，脚本取值时按平台过滤 |
| `sql-queries` 报 `usage.enabled extra_forbidden` | 1.9 的 BaseUsageConfig 无此字段 | 删掉 usage 段 |
| 采完血缘仍缺 PG→ODS | SeaTunnel 不经 Trino | 用 `ods_upstream.py` 直接 emit（或上 OpenLineage） |
| 界面搜不到表 | 采集没跑 / schema 不在 allow 列表 / 选错环境 PROD-DEV | 先用 `*` 全量搜索确认，再查 recipe |
| 数据血缘页空白 | 该表确实没有血缘（孤立表，如 `ads_top_products` 的下游） | 属正常，看上游即可 |

### 12.7 截图与脚本留档

| 文件 | 内容 |
|---|---|
| `working/datahub/shots/05-lineage-zoom.png` | `dwd_order_detail` 血缘全景（5 上游 + 多条下游） |
| `working/datahub/shots/06-impact.png` | 影响分析视图（下游列表 + Degree/Type/Platform 筛选） |
| `working/datahub/shots/02-search.png` | 全局搜索结果页 |
| `working/datahub/shoot_ui.py` | 无头 Chrome + CDP 自动截图脚本（可复用做 UI 巡检） |
| `working/datahub/check_lineage.py` | GraphQL 血缘复核 |

## 十三、验收清单

| # | 验收点 | 命令/期望（实测值） |
|---|---|---|
| 1 | 镜像入库 | Harbor `acryldata/datahub-{gms,frontend-react,actions,upgrade}:v1.9.0` + `hub/opensearch:2.19.5` + `bitnamilegacy/{kafka,mysql}` + `hub/busybox:latest` |
| 2 | prerequisites Running | OpenSearch 1/1、Kafka 1/1、MySQL 1/1；OpenSearch `curl localhost:9200` 返回 tagline |
| 3 | system-update 完成 | `dh-system-update` Job Completed（MySQL 建表 + OpenSearch 建索引） |
| 4 | 主 chart Running | gms 1/1、frontend 1/1、actions 1/1；`helm list` 显示 dh deployed |
| 5 | UI 可登录 | `http://192.168.40.180:30745` → 200；`POST /logIn` datahub/datahub → 200 + 会话 cookie |
| 6 | GMS 健康 | CLI Pod `curl http://dh-datahub-gms:8080` 经 frontend /health → GOOD |
| 7 | 采集成功 | recipe 执行：25 events、2 tables、REST sink 无 failures |
| 8 | 搜索命中 | `spark_orders` 搜索 total=2（trino + iceberg 平台实体）；全量 4 datasets |
| 9 | schema 正确 | spark_orders 字段 id/user_id/amount/dt（NUMBER/NUMBER/NUMBER/DATE） |
| 10 | 资产化 | Owner=urn:li:corpuser:datahub、Tag=urn:li:tag:Core、description 均可回查 |
| 11 | 血缘 | agg 表 upstream total=1（DownstreamOf spark_orders），UI Lineage 页签可见连线 |
| 12 | 资源 | 稳态合计约 3.6Gi（gms 1190 + opensearch 903 + frontend 462 + kafka 414 + mysql 391 + actions 168 Mi） |

全过，这一节完成。

## 十四、小结

本教程打通了数据栈的「资产层」：**在 K8S 上用本地 chart 部署 DataHub v1.9.0 全家桶（OpenSearch/Kafka/MySQL + GMS/frontend/actions），并用 acryl-datahub CLI 真实采集了 Trino/Iceberg 的元数据（spark_orders），完成 Owner/Tag/描述资产化与表级血缘上报**。最关键的实测发现有三个：① **v1.9.0 拒绝 ES 7.x**，搜索后端必须换 OpenSearch 2+（报错信息直指 `compatibility.override_main_response_version` 场景）；② **prerequisites 的 release 名被主 chart 的默认值写死**（`prerequisites-mysql/prerequisites-kafka`），起错名字会让 system-update Job 卡死在 TCP 探活；③ opensearch 子 chart 不认 `global.imageRegistry`，镜像前缀要用它自己的 `global.dockerRegistry`。

至此数据栈完整闭环：**PG/Iceberg（存数）→ Spark/SeaTunnel（入湖）→ Trino/Kyuubi/Doris（查询）→ DolphinScheduler（调度）→ DataHub（资产地图与血缘）**——所有系统的数据资产在一个界面可搜、可看、可评估影响。

---

## 附录 A：本次实跑踩坑记录

1. **DataHub v1.9.0 拒绝 Elasticsearch 7.x（最关键）**
   prerequisites 默认渲染 ES 7.17.3，安装不报错，但 system-update Job（dh-system-update）启动即抛 `IllegalStateException: A 7.x search-engine version is not supported as a DataHub search backend`，pre-install 超时 → helm INSTALLATION FAILED。**解法**：`--set elasticsearch.enabled=false --set opensearch.enabled=true`，用 OpenSearch 2.19.5（主 chart 默认 host 就是 `opensearch-cluster-master`）。
2. **prerequisites release 名必须叫 `prerequisites`**
   主 chart 默认连接串写死 `prerequisites-mysql:3306` / `prerequisites-kafka:9092`。release 叫 `prereq` 时服务名变成 `prereq-mysql`，system-update Job 日志 `[datahub-wait] TCP prerequisites-mysql:3306 ... Timeout`，helm 报 `timed out waiting for the condition`。**解法**：release 命名 `prerequisites`（或全套 `--set global.sql.datasource.host` 等 5 处覆盖，改名省事）。
3. **opensearch 子 chart 模板 nil pointer**
   渲染报 `nil pointer evaluating interface {}.enabled`（serviceMonitor/securityconfig）。**解法**：加 `--set opensearch{,3}.securityconfig.enabled=false --set opensearch{,3}.serviceMonitor.enabled=false` 四个 set 绕过。
4. **helm install 被中断后 release 卡 pending-install**
   SSH 断开杀掉 helm 客户端，release 状态停在 `pending-install`，重装报 `cannot re-use a name that is still in use`。**解法**：`helm -n datahub uninstall dh` 清掉状态再装；长命令一律 `nohup ... &` 在 master 上脱离会话跑。
5. **opensearch 子 chart 不认 global.imageRegistry**
   `global.imageRegistry=harbor:443` 只对 bitnami 系子 chart 生效；opensearch 子 chart 用自己的 `global.dockerRegistry` 键拼前缀，主容器和 busybox init 容器都要它。**解法**：`--set opensearch.global.dockerRegistry="harbor:443/"`。改完记得删 Pod 强制重建（STS 滚动受 backoff 影响）。
6. **trino 采集报 401：`Basic authentication or X-Trino-Original-User or X-Trino-User must be sent`**
   recipe 缺 `username`。**解法**：`config.username: datahub`（Trino 无密码认证，任意用户名）。
7. **GMS API 401：token 尾部带 CR/LF**
   token 从 cookie/文件提取后若带 `\r`，`Authorization: Bearer <token>\r` 直接 401（ingestion 之前一直莫名 401 的根因）。**解法**：`tr -d "\r\n"` 处理。
8. **recipe 的 `catalog` 字段不存在**
   pydantic 报 `Extra inputs are not permitted`。Trino source 的语义是 `database: <catalog>`（描述就叫 "database (catalog)"），schema 过滤用 `schema_pattern.allow`。
9. **v1.9 登录端点是 `/logIn`，不是 `/authenticate`**
   老文档的 `POST /authenticate` 实测 404。`POST /logIn` 返回 200 并下发含 JWT 的 `PLAY_SESSION` cookie；`/generatePersonalAccessToken` 也 404，token 从 cookie payload 的 `data.token` 提取。

## 附录 B：最终 values / 文件全量参考

本地留档目录 `working/datahub/`：

| 文件 | 用途 |
|---|---|
| `master-logs.txt` | master 上实测的 helm values（dh / prerequisites）与安装脚本 `dh-reinstall.sh` 留档 |
| `trino-recipe.yml`（正文 5.3） | 采集 recipe（token 需自行生成后填入） |
| `enrich.py` / `lineage.py`（正文 6.1/6.2） | 资产化与血缘上报脚本 |

统一变量速查：

| 项 | 值 |
|---|---|
| 命名空间 | `datahub` |
| prerequisites release | `prerequisites`（chart datahub-prerequisites-0.3.1） |
| 主 release | `dh`（chart datahub-1.1.13，app v1.9.0） |
| 镜像 | `harbor:443/acryldata/datahub-{gms,frontend-react,actions,upgrade}:v1.9.0`、`harbor:443/hub/opensearch:2.19.5`、`harbor:443/bitnamilegacy/{kafka,mysql}`、`harbor:443/hub/busybox:latest` |
| UI | `http://192.168.40.180:30745`（NodePort 30745，容器 9002） |
| 默认账号 | `datahub` / `datahub` |
| GMS | `dh-datahub-gms:8080`（集群内，RESTLI + GraphQL） |
| MySQL 密码 secret | `mysql-secrets`（root 密码 datahub123） |
| 采集验收对象 | `urn:li:dataset:(urn:li:dataPlatform:trino,iceberg.demo.spark_orders,PROD)` |
| 资源 | OpenSearch 1Gi/1536Mi（堆 512m）、Kafka 512Mi/1Gi、MySQL 512Mi/1Gi、GMS 1Gi/2Gi、frontend 512Mi/1400Mi、actions 256Mi/512Mi |

## 附录 C：清场步骤（本篇部署默认保留）

```bash
# 1. 按清场约定：datahub ns 保留（后续教程/演示用），只清理临时资源
kubectl -n datahub delete pod datahub-cli --force --grace-period=0   # 临时 CLI Pod（已删）
rm -f /root/dh-token.txt /tmp/trino-recipe.yml /tmp/enrich.py /tmp/lineage.py   # 含 token/配置的临时文件（已删）

# 2. 保留项（不要删）：
#    Harbor 里的 acryldata / bitnamilegacy / hub/opensearch / hub/busybox 镜像
#    /opt/charts/datahub/ 下两个 chart tgz
#    working/datahub/ 留档
#    NodePort 30745 映射

# 3. 如需彻底删除（一般不要做）：
# helm -n datahub uninstall dh && helm -n datahub uninstall prerequisites
# kubectl -n datahub delete pvc --all && kubectl delete ns datahub
# 注意：MySQL/OSS 数据在 local-path PVC 上，删 ns 即全丢
```

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| system-update Job 日志 `A 7.x search-engine version is not supported` | 用了 ES 7.x | 换 OpenSearch 2+（本篇路线）或 ES 8+ |
| helm 报 `timed out waiting for the condition`，Job 卡 `[datahub-wait] TCP prerequisites-mysql:3306 Timeout` | prerequisites release 名不是 `prerequisites` | 卸载后以正确 release 名重装 |
| helm 渲染报 `nil pointer evaluating interface {}.enabled` | opensearch 模板分支取空值 | 加 4 个 securityconfig/serviceMonitor `enabled=false` |
| 镜像 Pull 失败 `docker.io/hub/busybox` | opensearch 子 chart 无 registry 前缀 | `--set opensearch.global.dockerRegistry="harbor:443/"`，删 Pod 重建 |
| 重装报 `cannot re-use a name that is still in use` | 上次 install 被中断，release 卡 pending | `helm uninstall` 后重装 |
| recipe 报 `Extra inputs are not permitted`（catalog） | recipe 写了 `catalog:` | 改 `database: <catalog名>` + `schema_pattern.allow` |
| 采集报 `401 ... X-Trino-User must be sent` | recipe 缺 username | 加 `username: datahub` |
| sink 报 `error 401`（GMS） | token 带 CR/LF 或过期 | `tr -d "\r\n"`；过期重新生成 |
| Pod 反复 ImagePullBackOff | 镜像没入库/前缀错 | 用渲染命令核对 image 字符串，补推镜像 |
| GMS OOM/反复重启 | 默认堆偏高 | limits 2Gi + requests 1Gi（默认即此，勿再压） |
| Kafka Pod 启动重启 1 次 | KRaft 单节点选主 | 正常现象，等它 Running |
| UI 打不开 30745 | 用了 127.0.0.1 | 本环境 NodePort 必须用节点 IP（教程 08/10/11 同款） |

## 附录 E：生产化进阶（本次未实施）

> **规划，非操作步骤**。学习版单节点 + 小堆足够；生产应按下表升级：

| 项目 | 当前（已实施） | 生产（未实施） |
|---|---|---|
| 搜索后端 | OpenSearch 2.19.5 单节点 | OpenSearch 3 节点集群（chart 支持 opensearch3 双集群灰度迁移） |
| MySQL | 单实例 8.0.40 | 主从 + 定期备份；或外部 RDS |
| Kafka | KRaft 单节点 | 3 节点集群 + SCRAM 认证 |
| Neo4j | 禁用（GMS 图实现） | 大规模字段级血缘性能不足时启用（512Mi+） |
| 采集调度 | 手动 CLI | recipe 挂 DolphinScheduler 定时执行 + ingestion-on-k8s（UI 声明式采集） |
| 认证 | 默认账号 | 对接 OIDC/LDAP，Access Token 按人管理 |
| 血缘 | 手动 PatchBuilder 上报 | Spark/Trino OpenLineage 集成自动上报 |

生产化需先把 ES 8 / OpenSearch 3 / bitnami 镜像经加速通道入库（本机通道清单见附录 A 坑 1/正文 Step 1），chart 支持平滑切换搜索后端（`global.elasticsearch.clusters` 多集群配置）。
