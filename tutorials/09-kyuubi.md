# 教程09：Kyuubi SQL 服务化

> 前置条件：教程 01（MinIO）、02（PostgreSQL）、04/05（Iceberg REST + 入湖）、07（Spark 写湖表）已完成；教程 07 产出 `demo.spark_orders`（1000 行）作为本教程的查询对象。
> 本教程链路：**Beeline → Kyuubi → Spark(local) → Iceberg REST → MinIO(S3)**，引擎与 server 同 Pod（local 模式）。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。

## 一、学习目标

1. 理解 Kyuubi 的定位：SQL 服务网关 + 引擎复用，与 Trino 的分工；
2. 搞清一个关键事实：**官方 Kyuubi 镜像是 binary 版，不含 Spark runtime**——用 initContainer 从 `spark:3.5.1` 镜像外挂完整 Spark，实测打通；
3. 用 ConfigMap + `subPath` 挂载 `kyuubi-defaults.conf`，避开覆盖镜像 conf 目录的坑；
4. 用 Beeline 连 `jdbc:hive2://localhost:10009`，跑通 `SELECT 1+1` 与湖表 `SELECT count(*)`；
5. 验证引擎复用与 USER 隔离（`share.level=USER`，换用户名拉新引擎）；
6. 掌握本环境 8 个高频坑（镜像启动命令、Spark runtime 缺失、beeline 路径、S3 region、warehouse 路径、表名、cp -a、内存 limit）。

## 二、Kyuubi 是什么：一句话定位

Kyuubi 是 **SQL 服务网关**：用户用任意 JDBC 客户端连一个固定地址 `jdbc:hive2://kyuubi:10009`，Kyuubi 在背后替你启动并复用一个 Spark 引擎来执行 SQL。它是"OneService"里 SQL 出口的角色——**分析师不需要知道 Spark 是什么，连接一个地址就能查湖仓**。

三个关键定位，用后端类比翻译：

- **SQL 网关 + 引擎托管**：一个常驻 server 接受 JDBC 连接，按需拉起 Spark 引擎。类比：一个带连接池和懒加载的 SQL 中间件，连接进来才 new 出真正的执行器；
- **引擎复用**：同一用户（或共享组）的多个会话复用同一个 Spark 引擎，避免每次冷启动。类比：线程池复用，而不是每请求 new Thread；
- **共享级别**：`server` 全局一个 / `group` 组内共享 / `user` 按用户隔离。类比：单例 / 按租户池化 / 每租户独立实例。

**与 Trino 的分工**（同一份湖表，两种消费方式）：

| | Trino（教程 08） | Kyuubi（本篇） |
|---|---|---|
| 架构 | MPP 常驻集群，Coordinator + Worker | 单 server + 按需 Spark 引擎 |
| 执行 | 发 SQL 秒级返回 | 首次拉引擎慢，之后复用 |
| 引擎 | 自带执行引擎 | 背后是 Spark SQL（重计算强） |
| 隔离 | catalog 级 | 引擎级（USER/GROUP/SERVER） |
| 定位 | 即席轻查询 | 重计算型 SQL 报表 |

在大栈中的位置：Spark 是「离线批写入」，Trino 是「分析师秒级即席查」，**Kyuubi 是「JDBC 生态里跑 Spark SQL 的服务出口」**——DBeaver/Hive 客户端这类只懂 `jdbc:hive2://` 的工具，靠它也能查湖仓。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| Kyuubi Server | 常驻的 JDBC/Thrift 网关，监听 10009 | 网关服务 / 连接池入口 |
| Engine | 真正执行 SQL 的 Spark 应用，按需启动、空闲回收 | 懒加载的执行器实例 |
| Share Level | 引擎共享粒度：`USER`（本篇）/ `GROUP` / `SERVER` / `CONNECTION` | 实例隔离策略（每租户 / 每分组 / 单例） |
| Engine Pool | 同一共享级别下预热的引擎数量，本篇为 1 | 池的初始大小 |
| Idle Timeout | 引擎空闲多久后自杀，本篇 `PT10M`（10 分钟） | 连接池 idle 回收时间 |
| local 模式 | `spark.master=local[*]`，引擎与 server 同 Pod，不向 K8S 申请资源 | 进程内线程池（本篇形态） |
| Beeline | Hive 自带的 JDBC 命令行客户端，学 Kyuubi 的第一步工具 | mysql/psql 命令行客户端 |
| Spark runtime | 真正跑 Spark SQL 的 jar 集合（spark-core/sql/catalyst 等） | 应用的运行时依赖 classpath |

> **本篇的形态**：`local[*]` + 引擎同 Pod。不配 K8S 模式（每引擎一个 Driver Pod + RBAC），本集群容量下最省资源、部署最简单。K8S 模式见附录 C。

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | — |
| Kyuubi | **1.9.2** | 镜像 `harbor:443/hub/apache/kyuubi:1.9.2`（Harbor 已就位） |
| Kyuubi 内置 Spark | **3.5.1 / Scala 2.12** | RELEASE 文件确认；但镜像**不含 runtime jar**（见坑 1） |
| 外挂 Spark runtime | **3.5.1** | 镜像 `harbor:443/hub/library/spark:3.5.1`（252 个 jar，Java 11；只取其 jars，不取其 JVM） |
| Iceberg runtime jar | iceberg-spark-runtime-3.5_2.12-1.6.0.jar | 宿主机 `/opt/spark-jars/`，与内置 Spark 3.5.1/scala2.12 **版本匹配** |
| Iceberg AWS jar | iceberg-aws-bundle-1.6.0.jar | S3FileIO 依赖，同上目录 |
| PostgreSQL driver | postgresql-42.7.3.jar | 同上目录（备用） |
| Iceberg REST | 1.6.0 | 教程 04/05 部署，NodePort 30818 |
| MinIO | — | 教程 01 部署；warehouse 桶，实际路径 `s3://warehouse/wh` |

> **为什么必须外挂 Spark**：Kyuubi 官方 `1.9.2` 镜像是 binary 发行版，`/opt/kyuubi/jars` 里有 186 个 jar，但**只有 kyuubi 自身与 hadoop/hive 客户端，没有 spark-core/spark-sql**；`externals/engines/spark/` 里只有 `kyuubi-spark-sql-engine_2.12-1.9.2.jar`（引擎壳），没有运行时。RELEASE 声明"built for Spark 3.5.1"只是编译目标版本，不含 jar。所以本篇用 initContainer 从 `spark:3.5.1` 镜像把完整 `/opt/spark` 复制进共享卷，再补上 iceberg jar。

## 五、Step 0：前置检查

```bash
# 1. Harbor 里 Kyuubi / Spark 镜像在位
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  /tmp/sshx/r.sh 'curl -sk -u admin:Harbor12345 "https://127.0.0.1/api/v2.0/projects/hub/repositories/apache%252Fkyuubi/artifacts?page_size=10" | grep -o "\"name\":\"[^\"]*\""'
# 期望："name":"1.9.2"

# 2. Iceberg REST 正常，且教程 07 的表在位
curl -s http://192.168.40.180:30818/v1/namespaces
# 期望：{"namespaces":[["demo"],["ods"]],...}
curl -s http://192.168.40.180:30818/v1/namespaces/demo/tables
# 期望含 "name":"spark_orders"

# 3. 三节点的 /opt/spark-jars/ 有 3 个 jar（hostPath 会用到）
ls -la /opt/spark-jars/
# iceberg-aws-bundle-1.6.0.jar / iceberg-spark-runtime-3.5_2.12-1.6.0.jar / postgresql-42.7.3.jar
```

> 若 `iceberg` / `minio` 命名空间还没部署，回头做教程 01/04/07。`ods` namespace 空属正常（教程 05 清场后留下元数据）。

## 六、Step 1：建命名空间

```bash
kubectl create namespace kyuubi
```

期望输出：`namespace/kyuubi created`（报 `AlreadyExists` 说明建过，直接往下走）。

## 七、Step 2：准备清单文件（核心）

保存为 `/root/kyuubi.yaml`。四段：ConfigMap（配置）+ initContainer 注入的 Spark runtime + Deployment（Kyuubi 本体）+ Service（固定入口）。

### 2.1 完整 yaml

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: kyuubi-conf
  namespace: kyuubi
data:
  kyuubi-defaults.conf: |
    kyuubi.frontend.protocols=THRIFT_BINARY
    kyuubi.frontend.bind.host=0.0.0.0
    kyuubi.frontend.thrift.binary.bind.port=10009
    kyuubi.engine.share.level=USER
    kyuubi.engine.pool.size=1
    kyuubi.engine.idle.timeout=PT10M
    spark.master=local[*]
    spark.submit.deployMode=client
    spark.driver.memory=768m
    spark.executor.memory=768m
    spark.sql.shuffle.partitions=4
    spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
    spark.sql.catalog.warehouse=org.apache.iceberg.spark.SparkCatalog
    spark.sql.catalog.warehouse.type=rest
    spark.sql.catalog.warehouse.uri=http://iceberg-rest.iceberg.svc.cluster.local:8181
    spark.sql.catalog.warehouse.warehouse=s3://warehouse/wh
    spark.sql.catalog.warehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO
    spark.sql.catalog.warehouse.s3.endpoint=http://minio.minio.svc.cluster.local:9000
    spark.sql.catalog.warehouse.s3.path-style-access=true
    spark.sql.catalog.warehouse.s3.access-key-id=admin
    spark.sql.catalog.warehouse.s3.secret-access-key=minio12345
    spark.sql.catalog.warehouse.s3.region=us-east-1
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kyuubi
  namespace: kyuubi
spec:
  replicas: 1
  selector:
    matchLabels: { app: kyuubi }
  template:
    metadata:
      labels: { app: kyuubi }
    spec:
      initContainers:
        - name: spark-runtime
          image: harbor:443/hub/library/spark:3.5.1
          command:
            - bash
            - -c
            - |
              set -e
              echo "copying Spark 3.5.1 runtime ..."
              cp -r /opt/spark/. /spark-dist/
              echo "injecting iceberg + aws + pg jars ..."
              cp /host-jars/*.jar /spark-dist/jars/
              echo "done. jar count: $(ls /spark-dist/jars/*.jar | wc -l)"
          volumeMounts:
            - { name: spark-dist, mountPath: /spark-dist }
            - { name: host-jars, mountPath: /host-jars, readOnly: true }
      containers:
        - name: kyuubi
          image: harbor:443/hub/apache/kyuubi:1.9.2
          command: ["bash", "-c", "/opt/kyuubi/bin/kyuubi run"]
          env:
            - { name: SPARK_HOME, value: /spark-dist }
            - { name: KYUUBI_JAVA_OPTS, value: "-Xmx512m" }
            - { name: AWS_REGION, value: us-east-1 }
          ports:
            - { name: thrift, containerPort: 10009 }
            - { name: webui, containerPort: 4040 }
          resources:
            requests: { cpu: 200m, memory: 512Mi }
            limits: { cpu: "2", memory: 3Gi }
          volumeMounts:
            - name: conf
              mountPath: /opt/kyuubi/conf/kyuubi-defaults.conf
              subPath: kyuubi-defaults.conf
            - { name: spark-dist, mountPath: /spark-dist }
      volumes:
        - name: conf
          configMap: { name: kyuubi-conf }
        - name: spark-dist
          emptyDir: {}
        - name: host-jars
          hostPath: { path: /opt/spark-jars, type: Directory }
---
apiVersion: v1
kind: Service
metadata:
  name: kyuubi
  namespace: kyuubi
spec:
  selector: { app: kyuubi }
  ports:
    - { name: thrift, port: 10009, targetPort: 10009 }
    - { name: webui, port: 4040, targetPort: 4040 }
```

### 2.2 逐段解释（为什么这么写）

| 段落 | 关键点 | 原因（实测） |
|---|---|---|
| initContainer `spark-runtime` | `cp -r /opt/spark/. /spark-dist/` | 把 spark:3.5.1 的 252 个 jar 复制进共享 emptyDir；**不能用 `cp -a`**，保留时间戳在 emptyDir 挂载点报 `Operation not permitted`（坑 6） |
| initContainer | `cp /host-jars/*.jar /spark-dist/jars/` | 补入 iceberg runtime + aws bundle + pg driver，最终 jar 数 **255** |
| 主容器 env | `SPARK_HOME=/spark-dist` | 覆盖镜像的空 SPARK_HOME，让 `kyuubi run` 能找到 spark-submit 与 jars（坑 1） |
| 主容器 env | `AWS_REGION=us-east-1` | S3FileIO region 双保险之一（坑 4） |
| 主容器启动命令 | `/opt/kyuubi/bin/kyuubi run` | 镜像里是 `bin/kyuubi` 不是 `bin/kyuubi.sh`，前台运行用 `run`（坑 2） |
| conf 挂载 | `subPath: kyuubi-defaults.conf` | 只挂单文件，不覆盖整个 `/opt/kyuubi/conf`（里面还有 `kyuubi-env.sh.template` 等，坑 3） |
| catalog `warehouse` | `type=rest` + REST uri | 与教程 07/08 走同一个 REST 目录服务 |
| catalog `warehouse` | `warehouse=s3://warehouse/wh` | 实际 warehouse 路径带 `/wh`（坑 5） |
| catalog `warehouse` | `s3.region=us-east-1` | 写进 kyuubi-defaults.conf 的 `spark.*` 会传给引擎，`SET` 验证已生效（坑 4） |
| resources | `limits memory: 3Gi` | 实测单引擎约 700MB、3 引擎并发约 1.6Gi，原稿 1Gi 必 OOM（坑 8） |

> **key 名注意**：S3 凭证用 `s3.access-key-id` / `s3.secret-access-key`（教程 07 同款），不是 `access-key` / `secret-key`。

## 八、Step 3：部署

```bash
kubectl apply -f /root/kyuubi.yaml
```

期望输出三行：`configmap/kyuubi-conf created` / `deployment.apps/kyuubi created` / `service/kyuubi created`。

## 九、Step 4：等它就绪

```bash
kubectl -n kyuubi get pod -w
```

期望输出：`kyuubi-xxxxx   1/1   Running`。首次会先跑 initContainer（从镜像复制 252 个 jar，约 10~20 秒），再起 server，整体 30~60 秒。

确认 initContainer 与 server 日志：

```bash
# initContainer：确认 jar 注入成功
kubectl -n kyuubi logs deploy/kyuubi -c spark-runtime
# 期望末尾：done. jar count: 255

# 主容器：确认 SPARK_HOME 与版本
kubectl -n kyuubi logs deploy/kyuubi --tail=20
# 期望：SPARK_HOME: /spark-dist
#       Version: 1.9.2 ... Spark: 3.5.1
```

## 十、Step 5：Beeline 连接执行 SQL

### 10.1 非交互（验收用，推荐）

镜像没把 beeline 放进 PATH，用全路径 `/opt/kyuubi/bin/beeline`，`-e` 直接执行：

```bash
kubectl -n kyuubi exec deploy/kyuubi -- \
  /opt/kyuubi/bin/beeline -u 'jdbc:hive2://localhost:10009/' -n kyuubi \
  --outputformat=tsv2 --silent -e 'SELECT 1+1'
```

实测输出：

```
(1 + 1)
2
```

> stderr 会有一行 `Warn: Not find kyuubi environment file /opt/kyuubi/conf/kyuubi-env.sh, using default ones...`，属正常噪音（我们用 subPath 只挂了 defaults，没挂 env 文件），不影响结果。

去掉 `--outputformat=tsv2` 就是默认的表格输出，验收时更直观（`--silent=true` 抑制 beeline 横幅，`2>/dev/null` 滤掉 Spark 的 INFO 日志）：

```bash
kubectl -n kyuubi exec deploy/kyuubi -- bash -lc 'cd $KYUUBI_HOME && bin/beeline --silent=true -u "jdbc:hive2://localhost:10009/" -e "select 1 as ok, current_user() as usr"' 2>/dev/null
```

![Kyuubi JDBC 连接成功：执行 select 1 返回 anonymous](../screenshots/18-kyuubi-jdbc.png)

这张表看着简单，但它同时证明了三件事：JDBC 协议通了（`jdbc:hive2://` 握手成功）、Spark 引擎拉起来了（SQL 被真正执行）、会话身份是 `anonymous`（本环境 `authentication=none`）。换成 DBeaver 连，看到的也是同一个结果，只是外面多了个连接树。

> 本环境 Kyuubi 的 Service 是 **ClusterIP**（`kyuubi.kyuubi.svc.cluster.local:10009`），没有 NodePort。所以**宿主机上的 DBeaver 直连是连不上的**，必须先做端口转发：
>
> ```bash
> kubectl -n kyuubi port-forward --address 0.0.0.0 svc/kyuubi 10009:10009
> ```
>
> `--address 0.0.0.0` 不能省，否则只监听 127.0.0.1，外部依旧连不上。然后 DBeaver 新建 Apache Hive 连接，Host 填节点 IP、Port `10009`、用户 `anonymous`、密码留空。

**第一次执行会慢**（实测约 7 秒完成，含拉起引擎）：Kyuubi 在 Pod 内拉起 Spark 引擎，日志可见 `Engine has been launched`。第二次执行同样的 SQL 明显变快——引擎复用，这正是 Kyuubi 的核心价值。

### 10.2 交互（学 Beeline 用）

进 Pod 用内置 Beeline 客户端连：

```bash
kubectl -n kyuubi exec -it deploy/kyuubi -- bash
beeline -u "jdbc:hive2://localhost:10009/"
```

> 注意：`bash` 里 beeline 不在 PATH，要敲 `/opt/kyuubi/bin/beeline`（或先 `export PATH=$PATH:/opt/kyuubi/bin`）。提示输入用户名填 `kyuubi`，密码留空回车。

出现 `0: jdbc:hive2://localhost:10009/>` 提示符后执行：

```sql
SELECT 1 + 1;
```

期望结果 `2`。退出：`!quit` 然后 `exit`。

## 十一、Step 6：通过 Iceberg catalog 查湖仓表

非交互连查（catalog 名是 `warehouse`，表是 `demo.spark_orders`）：

```bash
# 列命名空间
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SHOW DATABASES IN warehouse'
# 实测：demo / ods

# 列表
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SHOW TABLES IN warehouse.demo'
# 实测：spark_orders / t_probe

# 查行数（本教程关键验收）
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SELECT count(*) FROM warehouse.demo.spark_orders'
# 实测：1000

# 抽样
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SELECT * FROM warehouse.demo.spark_orders LIMIT 3'
# 实测：
# 1  1  344.59  2026-11-22
# 2  2  236.08  2026-11-21
# 3  3  407.41  2026-11-20

# 按天聚合（与教程 07 结果逐格对上）
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SELECT dt, count(*) cnt, sum(amount) total FROM warehouse.demo.spark_orders GROUP BY dt ORDER BY dt'
# 实测 7 行：
# 2026-11-17  143  38511.08
# 2026-11-18  143  33792.81
# 2026-11-19  143  34269.33
# 2026-11-20  143  34197.27
# 2026-11-21  143  36604.85
# 2026-11-22  143  37355.60
# 2026-11-23  142  40234.62
```

这一步成功，说明链路 **Beeline → Kyuubi → Spark → Iceberg REST Catalog → MinIO** 全部打通：分析师只需要一个 JDBC 地址，湖仓表就能查。

### 6.1 确认配置真的传给了引擎

Spark 配置写在 `kyuubi-defaults.conf` 里会透传给引擎。用 `SET` 验证：

```bash
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n kyuubi --outputformat=tsv2 --silent \
  -e 'SET spark.sql.catalog.warehouse.s3.region'
# 实测：spark.sql.catalog.warehouse.s3.region  us-east-1
```

引擎进程的环境变量也确认注入：

```bash
kubectl -n kyuubi exec deploy/kyuubi -- bash -lc \
  'for p in $(pgrep -f SparkSubmit); do echo PID=$p; tr "\0" "\n" < /proc/$p/environ | grep -E "^AWS_REGION=|^SPARK_HOME="; done'
# 实测：AWS_REGION=us-east-1 / SPARK_HOME=/spark-dist
```

## 十二、Step 7：引擎复用与 USER 隔离（可选验证）

`share.level=USER` 下每个用户名对应一个 Spark 引擎。用引擎进程数验证：

```bash
# 用 kyuubi 用户跑过查询后，数引擎进程
kubectl -n kyuubi exec deploy/kyuubi -- bash -lc 'echo COUNT=$(pgrep -fc SparkSubmit)'
# 实测：2（含 server 拉起的引擎进程）

# 换用户 alice 连接执行 SELECT 1
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n alice --outputformat=tsv2 --silent -e 'SELECT 1'
# 输出：1

# 再数引擎：应 +1
kubectl -n kyuubi exec deploy/kyuubi -- bash -lc 'echo COUNT=$(pgrep -fc SparkSubmit)'
# 实测：3（alice 拉起新引擎）

# alice 再次连接（复用，不再新增）
kubectl -n kyuubi exec deploy/kyuubi -- /opt/kyuubi/bin/beeline \
  -u 'jdbc:hive2://localhost:10009/' -n alice --outputformat=tsv2 --silent -e 'SELECT 2'
# 输出：2
kubectl -n kyuubi exec deploy/kyuubi -- bash -lc 'echo COUNT=$(pgrep -fc SparkSubmit)'
# 实测：3（不变 → 引擎复用）
```

结论：**换用户名 → 新引擎（隔离）；同用户名再连 → 复用同一引擎**。这正是 `share.level=USER` 的语义。

## 十三、验收清单

| # | 验收点 | 命令/期望（实测值） |
|---|---|---|
| 1 | 镜像 tag | Harbor `apache/kyuubi` 有 `1.9.2` |
| 2 | Pod Running | `kubectl -n kyuubi get pod` → `1/1 Running` |
| 3 | Spark runtime 注入 | initContainer 日志末尾 `done. jar count: 255`；主容器日志 `SPARK_HOME: /spark-dist` |
| 4 | 基础查询 | `SELECT 1+1` → `2` |
| 5 | 引擎复用 | 同用户第二次查询明显变快；引擎进程数不增 |
| 6 | 查湖表行数 | `SELECT count(*) FROM warehouse.demo.spark_orders` → `1000` |
| 7 | 数据对账 | 抽样 3 行、`GROUP BY dt` 7 行与教程 07 一致 |
| 8 | 配置透传 | `SET spark.sql.catalog.warehouse.s3.region` → `us-east-1` |
| 9 | USER 隔离 | 换 `alice` 引擎 +1，再连不增 |
| 10 | 资源够用 | `limits.memory=3Gi`；3 引擎并发实测约 1623Mi，无 OOM |

全过，这一节完成。

## 十四、小结

本教程打通了 JDBC 生态到湖仓的路：**Beeline（或任意 JDBC 工具）→ Kyuubi → Spark SQL → Iceberg REST → MinIO**。最关键的实测发现是官方 Kyuubi 镜像不含 Spark runtime，必须外挂——本篇用 initContainer 从 `spark:3.5.1` 复制完整 jar 并补入 iceberg 依赖，这是能在生产复用的标准姿势。

至此数据栈消费侧形成两条路：**Trino（秒级即席）+ Kyuubi（JDBC 生态、重计算、引擎复用）**。下一篇教程 10 是 DolphinScheduler，把前面所有手工命令编排成可视化 DAG。

---

## 附录 A：本次实跑踩坑记录

1. **镜像是 binary 版，不含 Spark runtime**
   `/opt/kyuubi/jars` 186 个 jar 无 spark-core/spark-sql；`externals/engines/spark/` 只有 `kyuubi-spark-sql-engine_2.12-1.9.2.jar` 引擎壳；`SPARK_HOME` 解析为空，直接 `kyuubi run` 跑查询会因找不到 spark-submit 失败。解法：initContainer 从 `harbor:443/hub/library/spark:3.5.1` 复制 `/opt/spark` 到 `/spark-dist`，主容器设 `SPARK_HOME=/spark-dist`。

2. **启动命令是 `bin/kyuubi` 不是 `bin/kyuubi.sh`**
   原稿写 `command: ["bash","-c","bin/kyuubi.sh run"]`，镜像里根本没有 `kyuubi.sh`。实测正确：`["bash","-c","/opt/kyuubi/bin/kyuubi run"]`（`run` = 前台运行，K8S 必须用前台，不能用 `start` 起后台守护进程）。

3. **conf 目录不要整体挂载**
   原稿把 ConfigMap 挂到 `/opt/kyuubi/conf` 整个目录，会盖掉 `kyuubi-env.sh.template`、`log4j2.xml.template` 等。实测用 `subPath: kyuubi-defaults.conf` 只挂单文件。副作用：beeline 会提示 `Not find kyuubi-env.sh`，属正常噪音。

4. **S3FileIO 的 region——第三回踩**
   报错 `SdkClientException: Unable to load region from any of the providers in the chain`。与教程 05（SeaTunnel 要 `AWS_REGION` env）、教程 08（Trino 要 `s3.region`）同源。本篇**双保险**：Pod env `AWS_REGION=us-east-1` + conf `spark.sql.catalog.warehouse.s3.region=us-east-1`（`SET` 验证已透传引擎）。

5. **warehouse 路径必须带 `/wh`**
   原稿写 `s3://warehouse/`，与 REST 服务端实际路径 `s3://warehouse/wh` 冲突（教程 05 踩过）。REST 模式下实测 `s3://warehouse/wh` 正确。

6. **`cp -a` 在 emptyDir 挂载点报 `Operation not permitted`**
   initContainer 首版用 `cp -a /opt/spark/. /spark-dist/`，报 `cp: preserving times for '/spark-dist/.': Operation not permitted` → CrashLoopBackOff。改用 `cp -r` 后成功。

7. **表名过时 + beeline 不在 PATH**
   原稿查 `warehouse.demo.orders`，实测对象是 `warehouse.demo.spark_orders`（1000 行，`demo.t_probe` 是另一张小表）。另外 beeline 不在 `$PATH`，容器里必须用全路径 `/opt/kyuubi/bin/beeline`。

8. **内存 limit 1Gi 必 OOM**
   实测 server JVM 512m + 单引擎 driver 约 741MB RSS；3 用户并发时 Pod 用 1623Mi。原稿 `limits.memory=1Gi` 不够，最终写死 `3Gi`（requests 512Mi），CPU limit `2`。

## 附录 B：最终 yaml 全量参考

见 Step 2.1 完整 yaml。本地留档：`working/kyuubi/kyuubi.yaml`。统一变量速查：

| 项 | 值 |
|---|---|
| 命名空间 | `kyuubi` |
| Deployment / Service | `kyuubi` |
| 镜像 | `harbor:443/hub/apache/kyuubi:1.9.2` + init `harbor:443/hub/library/spark:3.5.1` |
| JDBC | `jdbc:hive2://kyuubi.kyuubi.svc.cluster.local:10009/`（集群内）或 Pod 内 `jdbc:hive2://localhost:10009/` |
| catalog / 表 | `warehouse` / `warehouse.demo.spark_orders` |
| S3 | endpoint `http://minio.minio.svc.cluster.local:9000`，key `admin`/`minio12345`，region `us-east-1`，路径 `s3://warehouse/wh` |
| 资源 | requests 512Mi/200m，limits 3Gi/2 |

## 附录 C：清场步骤（本篇部署默认保留）

```bash
# 本篇 kyuubi ns 部署保留（后续教程用）；只清理本次验证产生的 alice 引擎：
# 引擎空闲 PT10M 会自动回收；若想立即回收，删 kyuubi Pod 让 Kyuubi 重建即可：
kubectl -n kyuubi delete pod -l app=kyuubi

# 如需彻底删除（一般不要做，后续教程还要用 SQL 服务）：
# kubectl delete namespace kyuubi

# 保留项（不要删）：
#   /opt/spark-jars/ 下的 3 个 jar（hostPath 依赖，三节点都要有）
#   iceberg NodePort 30818 与 demo.spark_orders 表
```

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| Pod `Init:CrashLoopBackOff`，日志 `Operation not permitted` | `cp -a` 保留时间戳失败 | 改 `cp -r` |
| 查询报找不到 spark-submit / class not found | 未注入 Spark runtime | 确认 initContainer 成功、`SPARK_HOME=/spark-dist`、jar count=255 |
| beeline `command not found` | beeline 不在 PATH | 用 `/opt/kyuubi/bin/beeline` |
| `Connection refused` | server 未就绪或引擎冷启动 | 等 `1/1 Running` 再连；首次查询约 7 秒 |
| `Unable to load region` | S3FileIO 缺 region | 确认 env `AWS_REGION` + conf `s3.region` 双保险 |
| `Table 'demo.orders' not found` | 表名过时 | 用 `warehouse.demo.spark_orders` |
| OOMKilled | limit 太小 | 写死 `limits.memory=3Gi` |
| `Not find kyuubi-env.sh` | subPath 只挂了 defaults | 正常噪音，忽略 |
| 想连集群外 JDBC 工具 | svc 是 ClusterIP | 可 patch NodePort（如 30909）从本地连，方法与教程 08 同 |

## 附录 E：进阶可选 —— K8S 模式 + 引擎池（本次未实施）

> **规划，非操作步骤**。每引擎一个独立 Driver Pod，多租户隔离更好，但要配 ServiceAccount 与 RBAC。本集群容量用 local 模式足够，进阶可自行验证。

| 项目 | 当前（已实施） | 进阶（未实施） |
|---|---|---|
| 引擎模式 | `local[*]`（同 Pod） | `k8s://https://kubernetes.default.svc:443`（独立 Driver Pod） |
| 引擎池 | 1 | 2（`kyuubi.engine.pool.size=2`） |
| 引擎堆 | 768m | 1.2G |
| Server | 512Mi / 3Gi | 512Mi / 3Gi（不变） |

进阶需在 `kyuubi-defaults.conf` 改 `spark.master=k8s://...`、`spark.submit.deployMode=cluster`、`spark.kubernetes.container.image=harbor:443/hub/library/spark:3.5.1`，并先建 SA + RBAC（`kubectl create sa kyuubi-engine -n kyuubi` + `clusterrolebinding ... --clusterrole=edit`）。验证：用 `u1`/`u2` 各连一次，`kubectl -n kyuubi get pods -l spark-role=driver` 应看到独立引擎 Pod。
