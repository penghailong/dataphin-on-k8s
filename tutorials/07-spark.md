# 教程07：Spark 批处理（Spark on K8S）

> 前置条件：教程 01（MinIO）、02（PostgreSQL）、04（Iceberg）已完成。
> 本教程不依赖 Kafka / SeaTunnel，是从零可复现的独立链路：**PostgreSQL → Spark → Iceberg(S3/MinIO)**。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-11-27）。

## 一、学习目标

1. 理解 Spark on K8s 的 Driver / Executor 模型，以及它与 YARN 模式的区别；
2. 用 Helm 安装 Spark Operator（版本必须与 K8s 1.25 匹配）；
3. 跑通最小作业 SparkPi，验证「提交 → 调度 → 执行 → 资源自动释放」闭环；
4. 跑通实战作业：读取 PG `platform.orders` 1000 行，写入 Iceberg 表 `demo.spark_orders`，并用 SQL 做聚合；
5. 掌握本环境 6 个高频坑的定位方法（CRD 校验、镜像版本、`local://` 只读、catalog 同名、S3 region、SA 权限）。

## 二、概念速览

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| Driver | 作业主进程，负责生成 DAG、切分 Stage、调度 Task、汇总结果 | 主线程 / 协调者 |
| Executor | 干活的 JVM 进程，按 Task 执行算子 | 线程池 worker |
| SparkApplication | Operator 的 CRD，一个 CR = 一次作业提交 | 一次 `docker run` 的声明 |
| Spark Operator | 监听 CR，负责创建 Driver/Executor Pod、上报状态、回收资源 | K8s 版的 YARN ApplicationMaster |
| Cluster 模式 | Driver 也跑在 Pod 里，客户端提交完即可退出 | 提交即返回 |
| 动态分配 | Executor 按需增减（`spark.dynamicAllocation`） | 线程池弹性扩容 |

**与 YARN 模式的本质区别**：YARN 需要常驻一整套 ResourceManager/NodeManager；Spark on K8s 直接把 Driver/Executor 调度成 Pod，**作业结束 Pod 消失，资源归还集群**。这正是数据栈把 Spark 放 K8s 上的核心原因。

### 架构与执行流

```
kubectl apply -f SparkApplication.yaml
        │
        ▼
spark-operator（controller）── watch CR ──► 创建 spark-xxx-driver Pod
        │
        ▼
Driver 启动 ── 请求 executor Pod ──► Operator 创建 spark-xxx-exec-N Pod
        │
        ▼
Driver 生成 DAG → 切 Stage → 派发 Task 给 Executor（gRPC/Netty）
        │
        ▼
作业完成 → Driver 退出 → Executor 自动销毁 → Pod 全部回收
```

## 三、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | **决定了 Operator 只能选 2.5.x**（见附录 B 第 1 条） |
| Spark | 3.5.1 | 镜像 `harbor:443/hub/library/spark:3.5.1`（含 Hadoop 3.3.4、Python 3） |
| Spark Operator | **2.5.2** | chart 2.6.0 的 CRD 在 1.25 上装不进去 |
| Iceberg Spark Runtime | 1.6.0 | 与教程 04 的 iceberg-rest 1.6.0 对齐 |
| iceberg-aws-bundle | 1.6.0 | 提供 AWS SDK（runtime jar 只有 `S3FileIO` 类，不含 SDK） |
| PostgreSQL JDBC | 42.7.3 | JDBC 读取 PG |

## 四、Step 0：准备物料

### 0.1 镜像

Spark 镜像 Harbor 里已有；Operator 控制器只有 2.6.0，需要补一个 2.5.2：

```bash
# 在 master（已配 insecure-registries 与 Harbor 信任）
docker pull ghcr.nju.edu.cn/kubeflow/spark-operator/controller:2.5.2
docker tag  ghcr.nju.edu.cn/kubeflow/spark-operator/controller:2.5.2 \
            harbor:443/ghcr/kubeflow/spark-operator/controller:2.5.2
docker push harbor:443/ghcr/kubeflow/spark-operator/controller:2.5.2
```

验证：

```bash
docker images | grep spark-operator
# harbor:443/ghcr/kubeflow/spark-operator/controller   2.5.2
```

> 若 `ghcr.nju.edu.cn` 不可用，可换 `docker.m.daocloud.io/kubeflow/spark-operator/controller:2.5.2`（参考教程 00 的镜像通道）。

### 0.2 三个节点准备 jar 目录（hostPath）

Spark 的 Driver 和 Executor 是两类 Pod，可能落在不同节点，**jar 必须在每个节点同一路径存在**。本教程统一放 `/opt/spark-jars`。

在 **180 / 181 / 182 三台机器**分别执行：

```bash
mkdir -p /opt/spark-jars && cd /opt/spark-jars
for f in \
  org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.0/iceberg-spark-runtime-3.5_2.12-1.6.0.jar \
  org/apache/iceberg/iceberg-aws-bundle/1.6.0/iceberg-aws-bundle-1.6.0.jar \
  org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar ; do
  n=$(basename $f)
  [ -f $n ] || curl -sL --max-time 180 -O https://maven.aliyun.com/repository/public/$f
done
ls -lh
```

预期三个文件：`40M` runtime、`30M` aws-bundle、`1.1M` pg 驱动。

> 为什么不用 `spark.jars.packages`？它会走 Ivy 到 Maven Central 下载，本环境外网受限且每个 Executor 都要重复下载。**离线环境一律预置 jar + hostPath**。

### 0.3 chart 落盘

```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm repo update
mkdir -p /opt/charts && cd /opt/charts
helm pull spark-operator/spark-operator --version 2.5.2 --untar
ls /opt/charts/spark-operator/Chart.yaml
```

## 五、Step 1：安装 Spark Operator

```bash
kubectl create ns spark --dry-run=client -o yaml | kubectl apply -f -

helm upgrade --install spark-operator /opt/charts/spark-operator \
  -n spark-operator --create-namespace \
  --set 'spark.jobNamespaces={spark}' \
  --set image.registry=harbor:443 \
  --set image.repository=ghcr/kubeflow/spark-operator/controller \
  --set image.tag=2.5.2
```

关键参数说明：

| 参数 | 作用 |
|---|---|
| `spark.jobNamespaces={spark}` | 只监听 `spark` 命名空间的 CR（否则默认 `default`） |
| `image.*` | 指向 Harbor，避免回源 ghcr.io |
| `--version 2.5.2` | 与 CRD 兼容性绑定，不可省 |

检查：

```bash
kubectl get crd | grep spark
# sparkapplications.sparkoperator.k8s.io
# scheduledsparkapplications.sparkoperator.k8s.io
# sparkconnects.sparkoperator.k8s.io

kubectl -n spark-operator get pods
# spark-operator-controller-xxxx   1/1  Running
# spark-operator-webhook-xxxx      1/1  Running

kubectl -n spark get sa
# spark-operator-spark   ← 作业的 Driver 必须用这个 SA
```

> 首次拉控制器镜像约 1 分 20 秒（Harbor 内部网络），Pod 会先 ContainerCreating，属正常。

## 六、Step 2：最小作业 SparkPi

### 6.1 作业定义

`spark-pi.yaml`：

```yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: spark-pi
  namespace: spark
spec:
  type: Scala
  mode: cluster
  image: harbor:443/hub/library/spark:3.5.1
  imagePullPolicy: IfNotPresent
  mainClass: org.apache.spark.examples.SparkPi
  mainApplicationFile: local:///opt/spark/examples/jars/spark-examples_2.12-3.5.1.jar
  sparkVersion: "3.5.1"
  restartPolicy:
    type: Never
  driver:
    cores: 1
    coreLimit: "1200m"
    memory: "512m"
    serviceAccount: spark-operator-spark
    labels:
      version: "3.5.1"
  executor:
    cores: 1
    instances: 2
    memory: "512m"
    labels:
      version: "3.5.1"
```

三个必填细节：

1. `mainApplicationFile: local:///...`——`local://` 表示「文件在镜像内」，Spark 不会去下载，直接复制到工作目录加载；
2. `driver.serviceAccount: spark-operator-spark`——Chart 会创建这个 SA 及其 Role（能创建/删除 Pod 和 ConfigMap），**不填会用 default，Driver 无权创建 Executor**；
3. `sparkVersion` 必须与镜像实际版本一致。

### 6.2 提交与观察

```bash
kubectl apply -f spark-pi.yaml
kubectl -n spark get pods -w
```

执行过程会看到三个 Pod（名字带随机 hash）：

```
spark-pi-driver                       1/1  Running
spark-pi-<hash>-exec-1                1/1  Running
spark-pi-<hash>-exec-2                1/1  Running
```

查看状态与日志：

```bash
kubectl -n spark get sparkapplication spark-pi \
  -o jsonpath='{.status.applicationState.state}'; echo
# SUBMITTED → RUNNING → COMPLETED

kubectl -n spark logs spark-pi-driver | grep "Pi is"
```

**实测输出**：

```
Pi is roughly 3.1399956999785
```

### 6.3 验收资源释放

```bash
kubectl -n spark get pods
# spark-pi-driver   0/1  Completed   ← Executor 已全部消失
```

Executor Pod 在作业完成后被 Driver 主动删除，Driver 停在 Completed——这就是「批作业跑完即释放资源」。

## 七、Step 3：实战作业 PG → Iceberg

### 7.1 脚本

`pg_to_iceberg.py`：

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("pg-to-iceberg").getOrCreate()

jdbc_url = "jdbc:postgresql://pg-postgresql.postgresql.svc.cluster.local:5432/platform"
df = (
    spark.read.format("jdbc")
    .option("url", jdbc_url)
    .option("dbtable", "orders")
    .option("user", "platform")
    .option("password", "plat@2026")
    .option("driver", "org.postgresql.Driver")
    .load()
)
print("[1] PG orders rows =", df.count(), flush=True)

df.createOrReplaceTempView("pg_orders")
spark.sql(
    "CREATE OR REPLACE TABLE demo.spark_orders USING iceberg AS SELECT * FROM pg_orders"
)
print("[2] written to Iceberg table demo.spark_orders", flush=True)

spark.sql(
    """
    SELECT dt, count(*) AS cnt, round(sum(amount), 2) AS amt
    FROM demo.spark_orders
    GROUP BY dt
    ORDER BY dt
    """
).show(10)

spark.sql(
    "SELECT snapshot_id, committed_at, operation FROM demo.spark_orders.snapshots"
).show(truncate=False)

spark.stop()
```

> 用 `CREATE OR REPLACE TABLE ... AS SELECT`（CTAS）而不用 `df.writeTo()`：后者对「catalog 名与 namespace 名相同」的场景会解析出错（附录 B 第 4 条），CTAS 语义最明确，且重跑幂等。

### 7.2 脚本进 ConfigMap

```bash
kubectl -n spark create configmap spark-iceberg-script \
  --from-file=pg_to_iceberg.py=./pg_to_iceberg.py \
  --dry-run=client -o yaml | kubectl apply -f -
```

### 7.3 作业定义

`spark-pg2iceberg.yaml`：

```yaml
apiVersion: sparkoperator.k8s.io/v1beta2
kind: SparkApplication
metadata:
  name: spark-pg2iceberg
  namespace: spark
spec:
  type: Python
  pythonVersion: "3"
  mode: cluster
  image: harbor:443/hub/library/spark:3.5.1
  imagePullPolicy: IfNotPresent
  mainApplicationFile: local:///opt/app/pg_to_iceberg.py
  sparkVersion: "3.5.1"
  restartPolicy:
    type: Never
  volumes:
    - name: spark-jars
      hostPath:
        path: /opt/spark-jars
        type: Directory
    - name: app-script
      configMap:
        name: spark-iceberg-script
  driver:
    cores: 1
    coreLimit: "1200m"
    memory: "1g"
    serviceAccount: spark-operator-spark
    envVars:
      AWS_REGION: us-east-1
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: minio12345
    volumeMounts:
      - name: spark-jars
        mountPath: /opt/spark-jars
        readOnly: true
      - name: app-script
        mountPath: /opt/app
  executor:
    cores: 1
    instances: 2
    memory: "1g"
    envVars:
      AWS_REGION: us-east-1
      AWS_ACCESS_KEY_ID: admin
      AWS_SECRET_ACCESS_KEY: minio12345
    volumeMounts:
      - name: spark-jars
        mountPath: /opt/spark-jars
        readOnly: true
  sparkConf:
    "spark.jars": "local:///opt/spark-jars/iceberg-spark-runtime-3.5_2.12-1.6.0.jar,local:///opt/spark-jars/iceberg-aws-bundle-1.6.0.jar,local:///opt/spark-jars/postgresql-42.7.3.jar"
    "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "spark.sql.defaultCatalog": "ice"
    "spark.sql.catalog.ice": "org.apache.iceberg.spark.SparkCatalog"
    "spark.sql.catalog.ice.type": "rest"
    "spark.sql.catalog.ice.uri": "http://iceberg-rest.iceberg.svc.cluster.local:8181"
    "spark.sql.catalog.ice.warehouse": "s3://warehouse/wh"
    "spark.sql.catalog.ice.io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
    "spark.sql.catalog.ice.s3.endpoint": "http://minio.minio.svc.cluster.local:9000"
    "spark.sql.catalog.ice.s3.path-style-access": "true"
    "spark.sql.catalog.ice.s3.access-key-id": "admin"
    "spark.sql.catalog.ice.s3.secret-access-key": "minio12345"
    "spark.sql.catalog.ice.s3.region": "us-east-1"
```

配置项逐条说明：

| 配置 | 作用 | 踩坑提示 |
|---|---|---|
| `spark.jars` | 三个 jar 注入 Driver 与 Executor 的 classpath | 必须 `local://` + 三节点同路径 |
| `*.extensions` | 启用 Iceberg 的 Spark SQL 扩展 | 缺它则 `USING iceberg` 语法不识别 |
| `*.catalog.ice.type=rest` | 对接教程 04 的 iceberg-rest 服务 | |
| `*.catalog.ice.io-impl=S3FileIO` | 用 AWS S3 客户端写 MinIO，不走 Hadoop S3A | runtime jar 有类无 SDK，需 aws-bundle |
| `*.s3.endpoint` / `path-style-access` | MinIO 兼容配置 | MinIO 必须 path-style |
| `s3.region` | 写入 catalog 属性 | **单靠它不够，必须配 `AWS_REGION` env**（附录 B 第 5 条） |
| `app-script` 挂 `/opt/app` | 脚本目录 | **不能挂 `/opt/spark/work-dir`**（附录 B 第 3 条） |

### 7.4 提交与观察

```bash
kubectl apply -f spark-pg2iceberg.yaml
kubectl -n spark get pods -w
```

成功时 Driver 日志（关键片段）：

```
[1] PG orders rows = 1000
INFO SnapshotProducer: Committed snapshot 7400600127843812786 (MergeAppend)
[2] written to Iceberg table demo.spark_orders

|        dt|cnt|     amt|
|2026-11-17|143|38511.08|
|2026-11-18|143|33792.81|
|2026-11-19|143|34269.33|
|2026-11-20|143|34197.27|
|2026-11-21|143|36604.85|
|2026-11-22|143|37355.60|
|2026-11-23|142|40234.62|

|snapshot_id        |committed_at           |operation|
|7400600127843812786|2026-11-27 05:04:45.617|append   |
```

### 7.5 三重交叉验证

```bash
# ① CR 状态
kubectl -n spark get sparkapplication spark-pg2iceberg \
  -o jsonpath='{.status.applicationState.state}'; echo     # COMPLETED

# ② Iceberg REST 目录（独立于 Spark 的视角）
curl -s http://192.168.40.180:30818/v1/namespaces/demo/tables
# {"identifiers":[{"namespace":["demo"],"name":"spark_orders"},{"namespace":["demo"],"name":"t_probe"}]}

# ③ MinIO 物理文件
kubectl -n minio exec deploy/minio -- sh -c 'ls /data/warehouse/wh/demo/spark_orders/data'
# 00000-2-xxxx-0-00001.parquet   （实测 5785 字节，1000 行）
```

三个视角全部一致，说明数据确实经 S3FileIO 落到了 MinIO，元数据在 iceberg-rest 背后的 PG 里。

## 八、Step 4：作业生命周期

| 状态 | 含义 | 常见原因 |
|---|---|---|
| `SUBMITTED` | CR 已被 Operator 接收，尚未起 Driver | 镜像拉取中 |
| `RUNNING` | Driver 与 Executor 在跑 | 正常 |
| `COMPLETED` | 正常结束，Executor 已回收 | 验收目标 |
| `FAILED` | 作业失败 | 看 Driver 日志 |
| `UNKNOWN` | Operator 无法判定 | 控制器异常 |

常用命令：

```bash
# 状态与事件
kubectl -n spark describe sparkapplication spark-pg2iceberg | tail -20
# Driver 日志
kubectl -n spark logs spark-pg2iceberg-driver --tail=100
# 作业运行期间看 Spark UI（可选）
kubectl -n spark port-forward <driver-pod> 4040:4040
# 重跑（CR 内容不变时 Operator 不会重新提交，必须删了再建）
kubectl -n spark delete sparkapplication spark-pg2iceberg
kubectl apply -f spark-pg2iceberg.yaml
```

## 九、验收清单

- [ ] `kubectl get crd | grep spark` 三个 CRD 存在
- [ ] `kubectl -n spark-operator get pods` 两个 Pod Running
- [ ] SparkPi 日志出现 `Pi is roughly 3.1`
- [ ] SparkPi 作业结束后 Executor Pod 消失，仅 Driver 为 Completed
- [ ] PG→Iceberg Driver 日志出现 `PG orders rows = 1000` 与 `[2] written to ...`
- [ ] Iceberg REST 的 `demo` namespace 下出现 `spark_orders`
- [ ] MinIO `/data/warehouse/wh/demo/spark_orders/data/` 有 parquet 文件
- [ ] 重跑一次不报错（CTAS 幂等）

## 十、清理（保留环境，只删作业）

```bash
kubectl -n spark delete sparkapplication spark-pi spark-pg2iceberg --ignore-not-found
kubectl -n spark delete configmap spark-iceberg-script --ignore-not-found
```

保留内容（后续教程要用）：`spark` / `spark-operator` 命名空间、Operator、`/opt/spark-jars`、Iceberg 表 `demo.spark_orders`（教程 08 Trino 会查它）。

## 附录 A：Spark 执行原理（后端视角）

```
RDD/DataFrame 算子链
   → DAG Scheduler 按宽依赖（shuffle）切 Stage
   → Task Scheduler 把 Task 派给 Executor（按数据本地性）
   → Executor 线程池并发执行，shuffle 落本地磁盘
```

- **窄依赖**（map/filter）：父分区到子分区一对一，可流水线执行，不落盘；
- **宽依赖**（groupBy/join）：需要 shuffle，落盘 + 网络传输，是性能瓶颈与调优点；
- **惰性求值**：`df.count()`、`show()`、写表才是 action，之前的 transform 只构图不执行——所以日志里 `[1]`、`[2]` 之前会有大段 INFO；
- **内存模型**：Executor 内存分为 execution（shuffle/join/cache）与 storage（persist），比例由 `spark.memory.fraction` 控制；
- **与 Flink 的差别**：Spark 批是「有界数据集、Stage 串行推进」；Flink 流是「无界、算子常驻、barrier 快照」。见附录 D。

## 附录 B：坑位清单（本环境实跑踩过）

1. **chart 2.6.0 装不上 K8s 1.25**
   报错：`spec.validation.openAPIV3Schema.properties[spec].properties[template].x-kubernetes-validations[0].rule: Forbidden: estimated rule cost exceeds budget`。
   原因：2.6.0 的 CRD 用了大量 CEL 校验规则，1.25 的 cost budget 更严格（1.27+ 才放宽）。
   处置：降 chart 到 **2.5.2**（CRD 无 CEL 规则），控制器镜像同步补 2.5.2。

2. **`local://` jar 被复制到 work-dir，而 work-dir 被 ConfigMap 覆盖成只读**
   报错：`java.nio.file.FileSystemException: /opt/spark/work-dir/xxx.jar: Read-only file system`，发生在 `SparkSubmit.prepareSubmitEnvironment`。
   处置：脚本挂到 `/opt/app`，`mainApplicationFile: local:///opt/app/xxx.py`，让 work-dir 保持可写。

3. **catalog 名与 namespace 同名导致标识符被吞（最隐蔽）**
   现象：`df.writeTo("demo.spark_orders")` 与 `CREATE OR REPLACE TABLE demo.spark_orders` 都报 `NoSuchTableException: Invalid table identifier: spark_orders`。
   原因：Spark 解析二段式名 `demo.spark_orders` 时，若首段命中已注册 catalog 名，会当成 `catalog.table`，namespace 被剥掉；Iceberg 要求必须有 namespace。
   处置：**catalog 改名 `ice`**，与 namespace（`demo`/`ods`）不重名。

4. **S3FileIO 报 `Unable to load region`**（与教程 05 同源）
   报错：`SdkClientException: Unable to load region from any of the providers...`。
   原因：catalog 属性 `s3.region` 没被 S3FileIO 采用，AWS SDK 只认 env / system property。
   处置：Driver 与 **Executor 都要**加 `AWS_REGION`、`AWS_ACCESS_KEY_ID`、`AWS_SECRET_ACCESS_KEY` 环境变量。

5. **Driver 用 default SA 无法创建 Executor**
   现象：Driver Running 但日志报 `pods is forbidden: User "system:serviceaccount:spark:default" cannot create resource "pods"`。
   处置：`driver.serviceAccount: spark-operator-spark`。

6. **只在一个节点放了 jar**
   现象：Executor 起来即 `ClassNotFoundException: org.apache.iceberg.spark.SparkCatalog`（Pod 落到了没 jar 的节点）。
   处置：三节点 `/opt/spark-jars` 全部就位；hostPath 类型用 `Directory`（不存在会直接 FailedMount，比 `DirectoryOrCreate` 更早暴露问题）。

7. **改完 yaml 重新 apply 没反应**
   现象：`kubectl apply` 后状态不变、日志不刷新。
   原因：Operator 只在 CR 发生「需要重新提交」的变更时才会重建 Driver；同名 CR 的重复 apply 常被判为无变化。
   处置：`delete sparkapplication` 后再 `apply`。

8. **`local://` 与相对路径**
   `mainApplicationFile` 用 `local://` 必须给**绝对路径**；写成 `local://opt/app/x.py` 会报找不到文件。

## 附录 C：三种提交方式对比

| 方式 | 命令 | 适用场景 |
|---|---|---|
| CRD（本教程） | `kubectl apply -f app.yaml` | 生产、可 GitOps、由 Operator 托管生命周期 |
| `spark-submit` 直连 | `spark-submit --master k8s://https://192.168.40.180:6443 --deploy-mode cluster ...` | 临时调试，需要本地有 Spark 客户端 |
| sparkctl / Spark Connect | `sparkctl create app.yaml` | 轻量客户端封装 |

本环境推荐 CRD：与 K8s 权限体系一致，无需在本地装 Spark 发行版。

## 附录 D：与教程 06 Flink 的定位差异

| 维度 | Spark（07） | Flink（06） |
|---|---|---|
| 数据处理模型 | 有界数据集，Stage 串行 | 无界流，算子常驻 |
| 生命周期 | 跑完即退出，Pod 回收 | 7×24 常驻 |
| 容错 | 失败重算（RDD 血缘 / Stage 重试） | checkpoint + 源端回放（barrier 快照） |
| 延迟 | 分钟级起 | 毫秒~秒级 |
| 状态 | 可选（`persist`/checkpoint） | 一等公民，必管 |
| 典型任务 | T+1 清洗、大表 Join、回刷历史 | 实时入湖、实时指标、CDC |
| 本栈位置 | 离线批 / 回刷 | 实时链路 |

二者不是替代关系：**Flink 管增量，Spark 管全量与回刷**。生产上常见组合是 Flink 做实时入湖，Spark 每天凌晨做 compaction / 重分区 / 历史回补。

## 附录 E：常见运维命令

```bash
# 全部作业及状态
kubectl -n spark get sparkapplications
# 作业详情（含事件）
kubectl -n spark describe sparkapplication <name> | tail -30
# 某个作业的所有 Pod
kubectl -n spark get pods -l spark-app-name=<name>
# 强杀作业（CR 删除会级联删除 Pod）
kubectl -n spark delete sparkapplication <name>
# 看 Operator 日志（CR 不生效时）
kubectl -n spark-operator logs deploy/spark-operator-controller --tail=100
# 清理失败作业残留的 ConfigMap
kubectl -n spark get cm | grep <name> | awk '{print $1}' | xargs -r kubectl -n spark delete cm
```

## 小结

本教程验证了 Spark on K8s 的最小生产闭环：**Operator 托管 CR → Driver 调度 Executor → 读写 S3 上的 Iceberg 表 → 资源自动回收**。四个关键决策点记住了就不会走弯路：Operator 版本跟 K8s 走（1.25 → 2.5.2）、jar 用 hostPath 三节点同路径、脚本目录避开 work-dir、catalog 名不要和 namespace 重名。

下一篇教程 08 用 Trino 查询这次写入的 `demo.spark_orders`，打通「离线写入 → 交互式查询」。

## 附录 F：动态分配详解（Dynamic Allocation）

固定 `executor.instances` 的问题：批作业的不同 Stage 对资源的需求差异极大（shuffle 阶段要 10 个 Executor，收尾阶段 1 个就够），固定数量要么浪费、要么不够。动态分配让 Executor **按负载自动增减**——把「跑完即释放」进一步细化成「闲了就释放，忙了再要」。

### F.1 增减的触发条件

| 方向 | 触发条件 | 关键参数（默认值） |
|---|---|---|
| 扩容 | 有 Task 排队等不到资源 | `schedulerBacklogTimeout`（1s）：排队持续超过 1s 就申请一批新 Executor；仍不够则按 `sustainedSchedulerBacklogTimeout`（1s）指数加倍继续申请 |
| 缩容 | 某 Executor 空闲超时 | `executorIdleTimeout`（60s）：空闲 60s 就杀掉；有缓存数据的 Executor 用 `cachedExecutorIdleTimeout`（默认无限，不杀） |

资源有硬顶：`maxExecutors`；也有保底：`minExecutors`（再闲也不低于这个数）。

### F.2 K8s 上的特殊前提：shuffle 数据怎么办

动态分配的经典难题：Executor 死了，它本地磁盘上的 shuffle 文件就没了，下游 Stage 读不到。YARN 靠 External Shuffle Service（常驻在每台 NodeManager 上）兜底；**K8s 没有这个东西**，Spark 3.0+ 给出的替代方案是 **shuffle tracking**：

```yaml
sparkConf:
  "spark.dynamicAllocation.shuffleTracking.enabled": "true"
```

原理：Driver 记录每个 Executor 上存了谁的 shuffle 数据，**不杀还持有 shuffle 数据的 Executor**（优先杀干净的）。残余风险：持有数据的 Executor 挂了，数据丢失 → 下游 Stage 触发**血缘重算**。所以动态分配最适合「重算代价小」的作业（纯转换类），大 shuffle + 长链路的作业要权衡。

### F.3 SparkApplication 里的写法

```yaml
spec:
  dynamicAllocation:
    enabled: true
    initialExecutors: 1    # 启动时的 Executor 数
    minExecutors: 1
    maxExecutors: 4
  executor:
    cores: 1
    memory: "1g"           # memory 仍要写，动态只变数量不变规格
  sparkConf:
    "spark.dynamicAllocation.shuffleTracking.enabled": "true"
```

Operator 会把 `initial/min/maxExecutors` 翻译成 `spark.dynamicAllocation.*` 配置。

### F.4 实测发现的一个隐蔽规则（本环境验证）

同时写了 `executor.instances: 2` 和 `initialExecutors: 1` 时，Driver 日志显示：

```
INFO Utils: Using initial executors = 2,
  max of spark.dynamicAllocation.initialExecutors, spark.dynamicAllocation.minExecutors
  and spark.executor.instances
```

**初始数量取三者最大值**——`executor.instances` 没删的话 `initialExecutors: 1` 不会生效。想从 1 个起步，必须把 `executor.instances` 删掉或设为 1。

### F.5 结束时的收尾行为

作业收尾阶段（所有 Stage 完成、Executor 空闲超过 60s），Driver 日志出现：

```
INFO KubernetesClusterSchedulerBackend: Shutting down all executors
```

这是动态分配的「最后一杀」：不管 minExecutors 设多少，作业结束时全部释放（minExecutors 只在作业运行中生效）。

### F.6 什么时候用、什么时候别用

| 适合 | 不适合 |
|---|---|
| 负载波动大的批作业（多 Stage、多分区） | 常驻流作业（负载恒定，动态没意义） |
| 共享集群、多作业错峰抢资源 | 依赖 Executor 本地缓存且重算代价大的作业 |
| 深夜批任务想省资源 | 小集群（本环境 3 节点、max 也没多少可抢，收益有限） |

本环境建议：学习阶段用固定 `instances: 2`（行为可预测）；等教程 11 DolphinScheduler 调度多个 Spark 任务时再开动态分配，观察多作业错峰时的扩缩容。
