# 教程08：Trino 交互式查询

> 前置条件：教程 01（MinIO）、02（PostgreSQL）、04（Iceberg REST）已完成；教程 07 产出 `demo.spark_orders` 作为本教程的查询对象。
> 本教程链路：**Trino → Iceberg REST → MinIO(S3)**，外加 **Trino → PostgreSQL** 联邦查询。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。

## 一、学习目标

1. 理解 Trino 的 MPP 架构（Coordinator / Worker / Stage / Split）与「不存数据」的定位；
2. 用 Helm 安装 Trino 435（本环境版本矩阵，注意 chart 的 `catalogs` 新写法）；
3. 配置 Iceberg catalog（REST + 原生 S3），直接查询教程 07 写入的湖表；
4. 配置 PostgreSQL catalog，跑通**联邦查询**：湖表 Join 业务库，一次 SQL 同时读两个数据源；
5. 开 NodePort 从本地 JDBC / SQL 工具直连；
6. 掌握本环境 5 个高频坑（`--set` 点号、chart 废弃字段、S3 region、PG 三段式命名、NodePort 类型）。

## 二、Trino 是什么：一句话定位

Trino（原 PrestoSQL）是**MPP 架构的交互式查询引擎**：用标准 SQL 查 Iceberg 湖表、关系库、Kafka 等任何接了 catalog 的数据源，秒级到分钟级返回，给数据分析师做即席查询（Ad-hoc）。

三个关键定位，用后端类比翻译：

- **不存数据**：Trino 只是「计算 + 连接器」，数据永远在 S3/PG/Kafka 里。类比：一个自带多种 JDBC 驱动的 SQL 解析器集群；
- **MPP（大规模并行）**：一条 SQL 被切成一串 Stage，每个 Stage 内部按数据分片（Split）并行扫。类比：Spark 的 Stage/Task 模型，只是全部由 SQL 驱动；
- **联邦查询**：一个 Trino 可以同时配置任意多个 catalog，**湖表和业务库在一条 SQL 里 Join**——这是它在大数据栈里不可替代的能力。

在大栈中的位置：Spark 是「离线批写入」，SeaTunnel/Flink 是「数据入湖」，**Trino 是「人坐在浏览器里问数据」**——前面所有教程写入的数据，最终都靠它被分析师看到。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| Catalog | 一类数据源的入口（`iceberg`、`postgresql`、`memory`…），SQL 三段式 `catalog.schema.table` | 一个注册好的 DataSource/连接池 |
| Schema | Catalog 内的命名空间（Iceberg 的 namespace、PG 的 schema） | database / namespace |
| Coordinator | 主节点：解析 SQL、生成计划、调度 Stage、汇总结果 | Spark Driver |
| Worker | 干活节点：真正扫数据、做算子 | Spark Executor |
| Stage | 查询计划按数据交换边界切成的一段 | Spark 的 Stage（同概念） |
| Split | Stage 内的最小数据分片（一个文件的一段） | Spark 的 Partition |
| Spill | 内存不够时把中间结果落盘继续跑，敢跑大查询的底气 | GC 救不了时的 swap |
| Iceberg 连接器 | 通过 REST catalog 读写 Iceberg 表，走原生 S3 文件系统 | 教程 04 REST 的又一个客户端 |

**Trino 与 Spark 的分工**（同一份数据，两种用法）：

| | Spark | Trino |
|---|---|---|
| 定位 | 批处理引擎（写为主） | 交互式查询引擎（读为主） |
| 交互方式 | 提交作业，等分钟级 | 发 SQL，秒级返回 |
| 谁在用 | 数据工程师写管道 | 分析师/业务查数据 |
| 写 Iceberg | 强（CTAS/MERGE） | 弱（能写，但不是主业） |

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | — |
| Trino | **435** | 镜像 `harbor:443/hub/trinodb/trino:435`（Harbor 已就位） |
| Trino Helm chart | 1.45.0 | chart appVersion 是 484，**必须显式钉 `image.tag=435`** |
| Iceberg REST | 1.6.0 | 教程 04 部署，NodePort 30818 |
| MinIO | — | 教程 01 部署 |
| PostgreSQL | 15.6 | 教程 02 部署 |

> **钉 tag 的原因**：chart 的 `image.tag` 默认为空，会回落到 chart appVersion（当前 484），而 Harbor 里只入了 435——不钉会 ImagePullBackOff。

## 五、Step 0：前置检查

```bash
# 1. Harbor 里 Trino 镜像在位
curl -sk -u admin:Harbor12345 \
  'https://harbor:443/api/v2.0/projects/hub/repositories/trinodb%252Ftrino/artifacts?page_size=10' \
  | grep -o '"name":"[^"]*"'
# 期望输出包含 "name":"435"

# 2. Iceberg REST 正常（教程 04 部署）
curl -s http://192.168.40.180:30818/v1/namespaces
# 期望：{"namespaces":[["demo"],["ods"]],...}

# 3. 教程 07 的表在位（本教程的查询对象）
curl -s http://192.168.40.180:30818/v1/namespaces/demo/tables
# 期望：{"identifiers":[...,"name":"spark_orders",...],...}
```

## 六、Step 1：安装 Trino（memory catalog）

### 1.1 关键前置：为什么必须用 values 文件

新版 chart（≥1.40）把 catalog 配置字段从 `additionalCatalogs` 换成了 `catalogs`，且**模板只接受字符串**。两个坑叠在一起：

- 老写法 `--set additionalCatalogs.memory.content='connector.name=memory'` 直接报模板错：
  `wrong type for value; expected string; got map[string]interface {}`
  （`--set` 还会把 `connector.name` 里的点解析成嵌套 key，双重踩坑）；
- 即使写成 values 文件，用 `additionalCatalogs` 字段也报同样的错——**已废弃**。

**正确写法**（本教程唯一可靠姿势）：values 文件 + `catalogs` 字段，值为属性文件文本（`|` 多行字符串）：

```bash
mkdir -p /root/trino-values
cat > /root/trino-values/values-memory.yaml <<'EOF'
catalogs:
  memory: |
    connector.name=memory
EOF
```

### 1.2 安装

```bash
helm repo add trino https://trinodb.github.io/charts
helm repo update
kubectl create ns trino

helm install trino trino/trino -n trino \
  --set image.registry=harbor:443 \
  --set image.repository=hub/trinodb/trino \
  --set image.tag=435 \
  --set server.workers=1 \
  -f /root/trino-values/values-memory.yaml

kubectl -n trino get pods
# trino-coordinator-xxx   1/1 Running
# trino-worker-xxx        1/1 Running
```

镜像拉取约 1 分钟（360MB），首次要等。注意 chart 默认还会带出 `tpch`、`tpcds` 两个测试 catalog，不用管，后面能当练手数据。

### 1.3 验证基础查询

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --execute 'select 1'
# "1"
```

> 非交互 CLI 的 stderr 会刷 `jline` 的 dumb terminal WARNING，属正常噪音，看 stdout 即可。

## 七、Step 2：memory catalog 练手

memory connector 是纯内存的「玩具库」，最适合验证 SQL 引擎本身通不通：

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --execute 'SHOW CATALOGS'
# "memory"  "system"  "tpcds"  "tpch"

kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'CREATE SCHEMA IF NOT EXISTS memory.demo'

kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'CREATE TABLE IF NOT EXISTS memory.demo.t1 AS SELECT * FROM UNNEST(SEQUENCE(1,1000)) AS t(id)'
# CREATE TABLE: 1000 rows

kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT count(*), avg(id) FROM memory.demo.t1'
# "1000","500.5"
```

## 八、Step 3：接入 Iceberg catalog（重点）

### 3.1 values 配置

```bash
cat > /root/trino-values/values-iceberg.yaml <<'EOF'
catalogs:
  memory: |
    connector.name=memory
  iceberg: |
    connector.name=iceberg
    iceberg.catalog.type=rest
    iceberg.rest-catalog.uri=http://iceberg-rest.iceberg.svc.cluster.local:8181
    fs.native-s3.enabled=true
    s3.region=us-east-1
    s3.endpoint=http://minio.minio.svc.cluster.local:9000
    s3.path-style-access=true
    s3.aws-access-key=admin
    s3.aws-secret-key=minio12345
EOF
```

逐条解释：

| 配置 | 含义 |
|---|---|
| `iceberg.catalog.type=rest` | 走教程 04 的 REST catalog（和 Spark/SeaTunnel 同一个目录服务） |
| `iceberg.rest-catalog.uri` | 集群内 Service 域名 |
| `fs.native-s3.enabled=true` | 用 Trino 原生 S3 文件系统（新版写法，不用 s3a） |
| `s3.region=us-east-1` | **必须加**，见附录 A 坑 3（和教程 05/07 同源坑） |
| `s3.path-style-access=true` | MinIO 用路径风格桶访问 |
| `s3.aws-access-key/secret-key` | MinIO 凭证 |

### 3.2 helm upgrade（滚动更新）

```bash
helm upgrade trino trino/trino -n trino \
  --set image.registry=harbor:443 \
  --set image.repository=hub/trinodb/trino \
  --set image.tag=435 \
  --set server.workers=1 \
  -f /root/trino-values/values-iceberg.yaml

kubectl -n trino get pods -w
# 新旧 Pod 滚动交替（滚动更新期间短暂出现 4 个 Pod 属正常）
# 最终：trino-coordinator-xxx 1/1 Running + trino-worker-xxx 1/1 Running
```

> catalog 配置写在 ConfigMap 里随 Pod 启动加载，**改 catalog 必须 helm upgrade**（滚动重建 Pod），不是改 ConfigMap 就生效。

### 3.3 查湖表（教程 07 的数据）

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --execute 'SHOW SCHEMAS FROM iceberg'
# "demo"  "information_schema"  "ods"

# 行数
kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT count(*) FROM iceberg.demo.spark_orders'
# "1000"

# 抽样
kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT * FROM iceberg.demo.spark_orders LIMIT 3'
# "1","1","344.59","2026-11-22"
# "2","2","236.08","2026-11-21"
# "3","3","407.41","2026-11-20"

# 按天聚合（与教程 07 的结果逐格对上）
kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT dt, count(*) cnt, sum(amount) total FROM iceberg.demo.spark_orders GROUP BY dt ORDER BY dt'
# "2026-11-17","143","38511.08"
# "2026-11-18","143","33792.81"
# ...共 7 行，最后一天 "2026-11-23","142","40234.62"
```

Trino 还能直接看 Iceberg 的元数据表（Spark 写入的快照史）：

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT snapshot_id, committed_at FROM iceberg.demo."spark_orders$snapshots"'
```

> `ods` schema 存在但为空是正常的——教程 05 实验后按附录清场删过 `ods.orders`，namespace 元数据留在 REST 目录里。重跑教程 05 会重建。

## 九、Step 4：接入 PostgreSQL catalog，跑联邦查询

### 4.1 加 postgresql catalog

```bash
cat > /root/trino-values/values-final.yaml <<'EOF'
catalogs:
  memory: |
    connector.name=memory
  iceberg: |
    connector.name=iceberg
    iceberg.catalog.type=rest
    iceberg.rest-catalog.uri=http://iceberg-rest.iceberg.svc.cluster.local:8181
    fs.native-s3.enabled=true
    s3.region=us-east-1
    s3.endpoint=http://minio.minio.svc.cluster.local:9000
    s3.path-style-access=true
    s3.aws-access-key=admin
    s3.aws-secret-key=minio12345
  postgresql: |
    connector.name=postgresql
    connection-url=jdbc:postgresql://pg-postgresql.postgresql.svc.cluster.local:5432/platform
    connection-user=platform
    connection-password=plat@2026
EOF

helm upgrade trino trino/trino -n trino \
  --set image.registry=harbor:443 \
  --set image.repository=hub/trinodb/trino \
  --set image.tag=435 \
  --set server.workers=1 \
  -f /root/trino-values/values-final.yaml
```

### 4.2 联邦查询：湖表 Join 业务库

先确认 PG catalog 的三段式——**PG 的 database 映射成 Trino catalog，schema 是 `public`**（不是 `platform`）：

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --execute 'SHOW SCHEMAS FROM postgresql'
# "information_schema"  "pg_catalog"  "public"
```

联邦 Join（Iceberg 湖表 × PG 业务表）：

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino \
  --execute 'SELECT s.id, s.amount, p.dt FROM iceberg.demo.spark_orders s
             JOIN postgresql.public.orders p ON s.id = p.id LIMIT 5'
# "1","344.59","2026-11-22"
# "2","236.08","2026-11-21"
# "3","407.41","2026-11-20"
# "4","49.36","2026-11-19"
# "5","459.73","2026-11-18"
```

这条 SQL 的意义：**Trino 同时连了 MinIO 上的湖和 PG 的业务库，把 1000 行湖表和 1000 行业务表在内存里 Join**——数据不需要先搬运到任何一方。生产上这就是「湖仓 + 业务库联查」的标准姿势（比如：订单明细在湖里，商户黑名单在业务库，一条 SQL 出报表）。

## 十、Step 5：开 NodePort 本地接入

默认 svc 是 ClusterIP，本地工具连不上。两处一起改（**必须同时改 type 和 nodePort**，只 patch nodePort 会报 Forbidden）：

```bash
kubectl -n trino patch svc trino --type=merge \
  -p '{"spec":{"type":"NodePort","ports":[{"name":"http","port":8080,"nodePort":30880}]}}'

kubectl -n trino get svc trino
# trino   NodePort   ...   8080:30880/TCP

curl -s http://192.168.40.180:30880/v1/info
# {"nodeVersion":{"version":"435"},"environment":"production","coordinator":true,...}
```

本地接入方式：

| 客户端 | 连接参数 |
|---|---|
| JDBC | `jdbc:trino://192.168.40.180:30880/iceberg/demo`（驱动 `io.trino:trino-jdbc:435`） |
| DBeaver | Trino 驱动，URL 同上，用户名随意（如 `trino`），无密码 |
| trino CLI（本地） | `trino --server http://192.168.40.180:30880 --catalog iceberg --schema demo` |
| Web UI | 浏览器开 `http://192.168.40.180:30880/ui`，看所有查询的执行计划与 Stage 统计 |

Web UI 值得一看：每条 SQL 的 Stage 拓扑、各 Worker 的扫描行数/耗时——这是理解 Trino MPP 执行最直观的入口。

## 十一、Trino 架构与执行原理（选读）

一条 SQL 进来后发生什么：

```
客户端提交 SQL
      │
      ▼
Coordinator：解析 → 逻辑计划 → 按 exchange 边界切成 Stage 树
      │                       （scan/agg/join/……）
      ▼
按表元数据把每个 scan Stage 切成 N 个 Split（一个文件的一段）
      │
      ▼
调度：把 Stage 的 Task 分发给 Worker，Split 在 Worker 内并行处理
      │
      ▼
Stage 间通过内存 exchange 传输数据（不够就 spill 落盘）
      │
      ▼
Coordinator 汇总 → 流式返回给客户端
```

和 Spark Stage 的对照：**概念几乎一一对应**（Stage/Task/Partition/宽窄依赖），差异只有两点——① Trino 由 SQL 驱动，优化器（CBO）自动改写计划；② Trino 的中间结果优先走内存 exchange，落盘（spill）是兜底而不是常规路径。所以 Trino 查询快，但大查询内存压力大——这也是它默认限制单查询内存（如 10GB）的原因。

这套架构不是纸面上的：`system.runtime.nodes` 直接把它查出来。下图是当前集群的实测——coordinator 一个（`coordinator = true`）、worker 一个（`coordinator = false`），两个都是 `active`，版本一致：

![Trino 集群节点：1 coordinator + 1 worker](../screenshots/15-trino-nodes.png)

```bash
kubectl -n trino exec deploy/trino-coordinator -- trino --output-format ALIGNED --execute 'TABLE system.runtime.nodes'
```

两处与网上教程不同，照抄容易翻车：

- **用 `TABLE` 而不是 `select *`**：`TABLE system.runtime.nodes` 是 SQL 标准语法，Trino 435 直接支持，命令短到能在一行里放下；写成 `select node_id, http_uri, ...` 六个字段，命令会长到终端换行，截图和复制都难受
- **Trino 435 的这张表只有 5 列**：`node_id / http_uri / node_version / coordinator / state`，**没有堆内存字段**。想看堆只能 `kubectl -n trino top pod` 或 JMX，网上写的 `heap_used` 之类会直接报列不存在
- `--output-format ALIGNED` 不能省，`--execute` 默认输出 CSV，没有表头

## 十二、验收清单

| # | 验收点 | 命令/期望 |
|---|---|---|
| 1 | 基础查询 | `select 1` → `"1"` |
| 2 | memory 表 | `SELECT count(*), avg(id) FROM memory.demo.t1` → `1000 / 500.5` |
| 3 | 查湖表 | `SELECT count(*) FROM iceberg.demo.spark_orders` → `1000` |
| 4 | 聚合对账 | 按天聚合 7 行，与教程 07 结果一致 |
| 5 | 联邦 Join | 湖表 Join PG 表返回 5 行 |
| 6 | 本地接入 | `curl http://192.168.40.180:30880/v1/info` → 200；JDBC/DBeaver 可连 |
| 7 | Web UI | `http://192.168.40.180:30880/ui` 可看查询历史与 Stage 统计 |

## 十三、小结

本教程打通了数据栈的「出口」：**Spark 写入的湖表，分析师用 Trino 秒级查到；业务库的表不用搬运就能和湖表 Join**。至此链路完整——PG（业务库）→ Spark/SeaTunnel（入湖）→ Trino（消费）。

下一篇教程 09 是 DolphinScheduler（工作流调度），把前面所有教程的手工命令编排成可视化 DAG。

## 附录 A：本次实跑踩坑记录

1. **`--set additionalCatalogs...` 报模板错**
   `wrong type for value; expected string; got map[string]interface {}`。
   双重原因：① `--set` 把 `connector.name` 里的点解析成嵌套 key；② 新版 chart 已废弃 `additionalCatalogs` 字段。**唯一可靠姿势：values 文件 + `catalogs` 字段 + `|` 多行字符串**。

2. **chart 不钉 tag 会拉 484**
   `image.tag` 默认空 → 回落 chart appVersion（484）→ Harbor 没有该 tag → ImagePullBackOff。必须 `--set image.tag=435`。

3. **S3FileIO 的「Unable to load region」——第三回了**
   报错 `SdkClientException: Unable to load region from any of the providers in the chain`，Pod CrashLoopBackOff。排查姿势：`kubectl logs <pod> --previous | grep -A12 "Unable to create injector"`。修复：catalog 配置加 `s3.region=us-east-1`。
   与教程 05（SeaTunnel 要 `AWS_REGION` env）、教程 07（Spark driver/executor 要 `AWS_REGION` env）同源——**AWS SDK v2 系（S3FileIO）拿到 region 之前不会自己猜，三个组件全部显式给**。

4. **PG catalog 的三段式不是 `postgresql.platform.orders`**
   PG 的 database（`platform`）映射成 Trino 的 catalog 名（由 connector 的 `connection-url` 决定 catalog 名叫 `postgresql`），Trino 里 schema 是 `public`。写 `postgresql.platform.orders` 会报 `Schema 'platform' does not exist`。正确：`postgresql.public.orders`。

5. **svc patch NodePort 被 Forbidden**
   `may not be used when type is 'ClusterIP'`。必须 type 和 nodePort 一起 patch：
   `-p '{"spec":{"type":"NodePort","ports":[...]}}'`。

6. **cli 噪音**：`trino --execute` 的 stderr 刷 jline dumb terminal WARNING，过滤即可，不影响结果。

## 附录 B：values 文件全量参考（最终版）

见 Step 4.1 的 `values-final.yaml`（memory + iceberg + postgresql 三 catalog）。本地留档：`working/trino/values-memory.yaml`、`values-iceberg.yaml`（含三 catalog 终版）。

## 附录 C：清场步骤

```bash
# 1. 删除 release（Pod/Service/ConfigMap/Secret 一并回收）
helm uninstall trino -n trino
kubectl delete ns trino

# 2. 建议保留的中间产物（重装要用）：
#    /root/trino-values/values-final.yaml   # catalog 配置
#    Iceberg NodePort 30818 与 demo.spark_orders 表不要动（教程 09 后续还用）

# 3. 如果把 svc 改成过 NodePort，helm uninstall 已随 svc 删除，无需额外清理
```

> 注意：`t1` 等 memory 表是纯内存的，Pod 一删即消亡，无需清理。

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| Pod CrashLoopBackOff | catalog 配置非法（region 缺失最常见） | `kubectl logs <pod> --previous \| grep -A12 injector` |
| ImagePullBackOff | tag 没钉/镜像不在 Harbor | 确认 `image.tag=435` 且 Harbor 有货 |
| `Catalog 'iceberg' does not exist` | upgrade 的 Pod 还没就绪，连到了旧 Pod | 等 `1/1 Running` 后再查 |
| `Schema 'platform' does not exist` | PG 三段式写错 | 用 `postgresql.public.orders` |
| 查询报 `exceeded memory limits` | 单查询内存上限 | 学习环境调 `query.max-memory`；大查询用 Spark 跑 |
| 表数据不对/为空 | 连错 catalog 或表被清场 | `SHOW SCHEMAS` / `SHOW TABLES` 先确认对象存在 |
