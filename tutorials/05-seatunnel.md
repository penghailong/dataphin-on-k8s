# 教程05：SeaTunnel 数据集成

> 目标：在集群里用 SeaTunnel 把 PostgreSQL 的 `orders` 表（1000 行）同步进 Iceberg，用 REST API 验收。
> 耗时：约 25 分钟。所有命令可直接复制执行。
> **注意**：本篇比前四篇多一个「补 jar」的准备步骤（Step 0），因为官方镜像不带 S3 支持。这是本篇唯一的新增依赖，跳过它后面全跑不通。

**怎么读这篇文档**

| 你看到的 | 含义 |
|---|---|
| 正文里的命令块 | 按顺序照敲，不用理解也能跑通 |
| 「期望输出」 | 用来判断这一步成功没 |
| 带【本环境】的说明 | 只对你这套集群成立（Harbor、命名空间、9.58 GiB worker），不是通用知识 |
| 文末附录 | 原理、坑、进阶方案。**第一次做可以完全跳过** |

---

## 一、它是什么（30 秒）

SeaTunnel 是**数据同步引擎**：把 MySQL、PostgreSQL、Kafka、文件里的数据搬到 Iceberg、Doris、Kafka 等目标。它是「配置驱动」的——写一个作业配置文件描述「从哪读、怎么转、写到哪」，不用写 Java 代码。

在本项目里它承担**批量同步**，实时 CDC 交给教程 06 的 Flink。

三个词记住就够：

- **Job 配置（hocon）** = 四段式 `env` / `source` / `transform` / `sink`，一个文件就是一次同步
- **local 模式** = 用镜像里的 `seatunnel.sh -m local` 在**一个容器里**跑一个作业，跑完退出；本篇全程用这种方式
- **BATCH / STREAMING** = `job.mode` 的两个值，跑完即止 / 常驻增量

【本环境】本篇走「一次性 Job」路线：作业跑完 Pod 就 `Completed`，不占常驻内存。想改成常驻 Zeta 集群 + REST 提交，见附录 D（本次未实施）。

---

## 二、动手前先确认三件事

```bash
kubectl get ns minio postgresql iceberg
kubectl -n postgresql get svc pg-postgresql
kubectl -n iceberg get svc iceberg-rest
```

**期望输出**：3 个命名空间都是 `Active`；两条 Service 分别监听 `5432` 和 `8181`。

再看 Iceberg REST 能不能正常应答（本篇最后一步用它验收）：

```bash
IP=$(kubectl -n iceberg get svc iceberg-rest -o jsonpath='{.spec.clusterIP}')
curl -s "http://$IP:8181/v1/namespaces"; echo
```

**期望输出**：`{"namespaces":[["demo"]],"next-page-token":null}`（`demo` 是教程 04 建的，可能已经包含 `ods`，都正常）。

三条都过不了就先回去做教程 01（MinIO）、02（PostgreSQL）、04（Iceberg）。

> 本篇**不需要 Trino**。教程 08 装完 Trino 之后，可以回过头用 SQL 再查一次，那是加分项，不是前置条件。

---

## 三、补依赖：让镜像认识 S3（本篇最关键的一步）

### 为什么要这一步

官方 `apache/seatunnel:2.3.8` 镜像里的 Iceberg connector 基于 **Iceberg 1.4.2**，但它**只带了 iceberg-core，没带 `iceberg-aws`**。后果是：一旦 sink 写 `s3://` 就会报

```
ClassNotFoundException: org.apache.iceberg.aws.s3.S3FileIO
```

这不是配置问题，缺的是类文件。必须补两个 jar，且版本**严格锁 1.4.2**（换版本会报 `does not implement FileIO`，社区 issue #8585 就是这个）。

而且**放的位置很讲究**：`lib/` 是父类加载器，`connectors/` 是 connector 的子加载器，两者互相看不见。把 jar 放 `lib/` 会报 `ClassNotFoundException: org.apache.iceberg.io.CredentialSupplier`（因为 iceberg-core 在 connector jar 里）。所以**必须把 jar 的类合并进 connector jar 本身**——这就是下面 initContainer 在做的事。

### Step 0.1 确认节点上有 jar

【本环境】两个 worker 上已经放好了：

```bash
ls -lh /opt/seatunnel-jars/    # 在 node1、node2 上执行
```

**期望输出**：

```
-rw-r--r-- 1 root root 188K  iceberg-aws-1.4.2.jar
-rw-r--r-- 1 root root  28M  iceberg-aws-bundle-1.4.2.jar
```

**没有的话怎么补**

在能上网的机器上下载：

```bash
curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws/1.4.2/iceberg-aws-1.4.2.jar
curl -LO https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.4.2/iceberg-aws-bundle-1.4.2.jar
```

两个 jar 分工不同，**都要**：
- `iceberg-aws-1.4.2.jar`（188K）提供 `org.apache.iceberg.aws.s3.S3FileIO` 等类
- `iceberg-aws-bundle-1.4.2.jar`（28M）提供 AWS SDK v2 运行时，它里面**不含** S3FileIO，别搞混

分发到每个节点（作业可能调度到任一 worker）：

```bash
for n in 181 182; do
  ssh root@192.168.40.$n "mkdir -p /opt/seatunnel-jars"
  scp iceberg-aws-1.4.2.jar iceberg-aws-bundle-1.4.2.jar root@192.168.40.$n:/opt/seatunnel-jars/
done
```


### Step 0.2 确认镜像自带 PG 驱动

```bash
kubectl -n default run drvchk --restart=Never \
  --image=harbor:443/hub/apache/seatunnel:2.3.8 --command -- \
  sh -c "ls /opt/seatunnel/lib | grep postgres"
kubectl -n default wait --for=jsonpath='{.status.phase}'=Succeeded pod/drvchk --timeout=90s
kubectl -n default logs drvchk
kubectl -n default delete pod drvchk
```

**期望输出**：`postgresql-42.4.3.jar`

看到了就说明 Step 6 的 Jdbc source 能直接用，不用另挂驱动。

> 这里用 `default` 命名空间，是因为 `seatunnel` 要到 Step 1 才建。

---

## 四、操作步骤

### Step 1 建命名空间

```bash
kubectl create namespace seatunnel
```

期望输出：`namespace/seatunnel created`（报 `AlreadyExists` 直接往下走）。

### Step 2 在 PG 里准备库、用户和源表

先建业务库和用户（`platform` 是演示用库，与教程 02 的 `iceberg_catalog` 互不影响）：

```bash
kubectl -n postgresql exec sts/pg-postgresql -- psql -U postgres -c "CREATE DATABASE platform"
kubectl -n postgresql exec sts/pg-postgresql -- psql -U postgres -c "CREATE USER platform WITH PASSWORD 'plat@2026'"
```

期望输出：`CREATE DATABASE` / `CREATE USER`。

【本环境】教程 02 已经把 `platform` 库和用户建好了，所以这两条大概率报 `already exists` 并且返回非 0 退出码——**这是正常的**，忽略，直接往下走。

再建源表：

```bash
kubectl -n postgresql exec sts/pg-postgresql -- psql -U platform -d platform -c "
DROP TABLE IF EXISTS orders;
CREATE TABLE orders(id bigint, user_id bigint, amount numeric(10,2), dt date);
INSERT INTO orders
SELECT g, g % 100, (random()*500)::numeric(10,2), current_date - (g % 7)
FROM generate_series(1,1000) g;"
```

期望输出：`DROP TABLE`、`CREATE TABLE`、`INSERT 0 1000` 三行。

这张表 1000 行、按 `dt` 散布在最近 7 天，后面用来验证「搬过去的数据一行不少」。

### Step 3 在 Iceberg 里建 `ods` 库

SeaTunnel 的 Iceberg sink 不会自动建库，目标库要先存在。用 REST 接口建（幂等，重复执行不会报错）：

```bash
kubectl -n iceberg run ns-ods --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 --command -- \
  sh -c 'if wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces | grep -q ods; then echo "STATUS: ods 已存在，跳过"; else wget -qO- --header="Content-Type: application/json" --post-data="{\"namespace\":[\"ods\"]}" http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces; fi'
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/ns-ods --timeout=60s
kubectl -n iceberg logs ns-ods
kubectl -n iceberg delete pod ns-ods
```

期望输出：第一次是 `STATUS: ods 已存在，跳过` 或一段含 `"namespace":["ods"]` 的 JSON；无论哪种，Pod 都必须是 `Succeeded`。

> 这里必须用**单行 `if/then/else`**。`cmd | grep && echo A || wget B` 这种链式短写在 busybox 里会**两个分支都执行**（教程 04 踩过），多行脚本传给 `sh -c` 也有同样问题。

### Step 4 跑冒烟作业：Fake → Console

先建作业配置（`st-smoke.yaml`）：

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: st-smoke
  namespace: seatunnel
data:
  smoke.conf: |
    env {
      parallelism = 1
      job.mode = "BATCH"
    }
    source {
      FakeSource {
        plugin_output = "fake"
        row.num = 16
        schema = {
          fields {
            id = "int"
            name = "string"
            score = "double"
          }
        }
      }
    }
    sink {
      Console {}
    }
---
apiVersion: batch/v1
kind: Job
metadata:
  name: st-smoke
  namespace: seatunnel
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: seatunnel
          image: harbor:443/hub/apache/seatunnel:2.3.8
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -e
              mkdir -p /opt/seatunnel/logs /tmp/st
              cp /cfg/smoke.conf /tmp/st/
              ./bin/seatunnel.sh --config /tmp/st/smoke.conf -m local
          resources:
            requests: { cpu: 200m, memory: 512Mi }
            limits:   { cpu: "1",  memory: 1Gi }
          volumeMounts:
            - { name: cfg, mountPath: /cfg }
      volumes:
        - name: cfg
          configMap: { name: st-smoke }
```

```bash
kubectl apply -f st-smoke.yaml
```

期望输出两行 `created`：`configmap/st-smoke`、`job.batch/st-smoke`。

> **注意**：这条 `apply` 不带 `-n` 也能建对，是因为 YAML 里两个对象都写了 `namespace: seatunnel`。但**后面所有查询都必须带 `-n seatunnel`**，漏了就报 `jobs.batch "st-smoke" not found`——Job 其实跑成功了，只是在 `default` 里查。

### Step 5 看冒烟作业结果

```bash
kubectl -n seatunnel wait --for=condition=complete job/st-smoke --timeout=180s
kubectl -n seatunnel logs job/st-smoke --tail=30
```

期望输出：先 `job.batch/st-smoke condition met`，日志里先出现一行 schema 声明：

```
output rowType: id<INT>, name<STRING>, score<DOUBLE>
```

紧接着 16 行数据（值随机，`rowIndex` 从 1 到 16）：

```
subtaskIndex=0  rowIndex=1:  SeaTunnelRow#tableId=default.default.default SeaTunnelRow#kind=INSERT : 1632906380, NsORF, 8.572653128840444E307
```

末尾还有一段 `Job Statistic Information`。

跑完之后 `kubectl -n seatunnel get jobs` 看到的就是这样——三条作业全部 `1/1`，其中 `st-smoke` 是最新提交的那次（51 秒跑完）：

![SeaTunnel 作业列表：三条全部 1/1](../screenshots/14-seatunnel-jobs.png)

`COMPLETIONS 1/1` 是「Job 层面成功」的判据；`DURATION` 是端到端耗时，冒烟作业 51 秒里有一半耗在引擎启动上。

看到 16 行就说明镜像能起、配置能解析、引擎能跑，接下来换真实数据源。

### Step 6 写 PG → Iceberg 的作业配置

保存为 `st-orders.yaml`。**注意 sink 段的结构和网上大多数教程不一样**——2.3.8 只认 `iceberg.catalog.config`，写 `catalog_type`/`catalog_uri` 这些顶层字段会被静默忽略：

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: st-orders
  namespace: seatunnel
data:
  orders.conf: |
    env {
      parallelism = 1
      job.mode = "BATCH"
    }
    source {
      Jdbc {
        url = "jdbc:postgresql://pg-postgresql.postgresql.svc.cluster.local:5432/platform"
        driver = "org.postgresql.Driver"
        user = "platform"
        password = "plat@2026"
        query = "select id, user_id, amount, dt from orders"
        plugin_output = "src"
      }
    }
    sink {
      Iceberg {
        catalog_name = "rest_backend"
        namespace = "ods"
        table = "orders"
        iceberg.catalog.config = {
          type = "rest"
          uri = "http://iceberg-rest.iceberg.svc.cluster.local:8181"
          warehouse = "s3://warehouse/wh"
          "io-impl" = "org.apache.iceberg.aws.s3.S3FileIO"
          "s3.endpoint" = "http://minio.minio.svc.cluster.local:9000"
          "s3.path-style-access" = "true"
          "s3.access-key-id" = "admin"
          "s3.secret-access-key" = "minio12345"
          "s3.region" = "us-east-1"
          "client.region" = "us-east-1"
        }
      }
    }
---
apiVersion: batch/v1
kind: Job
metadata:
  name: st-orders
  namespace: seatunnel
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      initContainers:
        - name: merge-jar
          image: harbor:443/hub/apache/seatunnel:2.3.8
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -e
              mkdir -p /work/connectors /tmp/aws
              cp /opt/seatunnel/connectors/connector-iceberg-2.3.8.jar /work/connectors/
              cd /tmp/aws
              jar xf /awsjar/iceberg-aws-1.4.2.jar org
              jar xf /awsjar/iceberg-aws-bundle-1.4.2.jar org software
              cd /work/connectors
              jar uf connector-iceberg-2.3.8.jar -C /tmp/aws org -C /tmp/aws software
              echo "MERGED size=$(du -h connector-iceberg-2.3.8.jar | cut -f1)"
          volumeMounts:
            - { name: out, mountPath: /work }
            - { name: s3jar, mountPath: /awsjar }
      containers:
        - name: seatunnel
          image: harbor:443/hub/apache/seatunnel:2.3.8
          env:
            - { name: AWS_REGION, value: us-east-1 }
            - { name: AWS_DEFAULT_REGION, value: us-east-1 }
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -e
              mkdir -p /opt/seatunnel/logs /tmp/st
              cp /cfg/orders.conf /tmp/st/
              ./bin/seatunnel.sh --config /tmp/st/orders.conf -m local
          resources:
            requests: { cpu: 200m, memory: 512Mi }
            limits:   { cpu: "1",  memory: 1Gi }
          volumeMounts:
            - { name: cfg, mountPath: /cfg }
            - { name: out, mountPath: /opt/seatunnel/connectors/connector-iceberg-2.3.8.jar, subPath: connectors/connector-iceberg-2.3.8.jar }
      volumes:
        - name: cfg
          configMap: { name: st-orders }
        - name: out
          emptyDir: {}
        - name: s3jar
          hostPath: { path: /opt/seatunnel-jars, type: Directory }
```

三处【本环境】必须对齐，错一个就跑不通：

1. **`password = "plat@2026"`** —— 就是 Step 2 建的那个，两处必须一致，否则只报 `password authentication failed`
2. **`warehouse = "s3://warehouse/wh"`** —— 与教程 04 的 `CATALOG_WAREHOUSE` 完全一致，写成 `s3://warehouse/` 表会建到别的目录，REST 里查不到
3. **`AWS_REGION` 环境变量** —— `s3.region` 写在 catalog config 里有时到不了 S3FileIO，加上 env 才稳（踩过：只写 config 会报 `Unable to load region`）

`source` 段用了全称域名 —— 跨命名空间调用不能写短名，短名只在同一个 namespace 内解析。

### Step 7 提交并确认作业结束

```bash
kubectl apply -f st-orders.yaml
kubectl -n seatunnel wait --for=condition=complete job/st-orders --timeout=300s
kubectl -n seatunnel logs job/st-orders --tail=30
```

期望输出：`job.batch/st-orders condition met`，日志末尾出现 `Job finished`，以及 `Job Statistic Information` 一段。

作业失败时 Pod 不会重试（`backoffLimit: 0`），直接 `kubectl -n seatunnel describe job st-orders` 看原因。

### Step 8 验收：看表、看行数、看文件

**第一项：表注册进 Catalog 了吗**

```bash
IP=$(kubectl -n iceberg get svc iceberg-rest -o jsonpath='{.spec.clusterIP}')
curl -s "http://$IP:8181/v1/namespaces/ods/tables"; echo
```

期望输出：

```json
{"identifiers":[{"namespace":["ods"],"name":"orders"}],"next-page-token":null}
```

本篇只跑了 `orders` 一张表，所以这里只有一条。等教程 10 的 5 个入湖作业全部跑完（表名统一规范化为 `ods_<源表>`），同一条命令返回的就是 5 张：

![Iceberg ods 命名空间下的 5 张表](../screenshots/19-iceberg-ods-tables.png)

> 上面截图走的是 NodePort `30818`，等价于这里的 `$IP:8181`。注意 NodePort 必须用**节点 IP**（`192.168.40.180:30818`），IPVS 模式下写 `127.0.0.1` 拿不到响应。

**第二项：行数对不对（本篇最关键的验收）**

```bash
curl -s "http://$IP:8181/v1/namespaces/ods/tables/orders" | grep -o '"total-records":"[0-9]*"' | head -1
```

期望输出：

```
"total-records":"1000"
```

这一行是从 Iceberg 的 snapshot summary 里读出来的真实记录数——不是文件数、不是估算值。看到 1000，就说明 PG 的 1000 行一行不少地写进了 Iceberg。

**第三项：文件真的落到 MinIO 了吗**

```bash
kubectl -n minio exec deploy/minio -- sh -c "ls -R /data/warehouse/wh/ods/orders"
```

期望输出（uuid 不同）：

```
/data/warehouse/wh/ods/orders:
data
metadata

/data/warehouse/wh/ods/orders/data:
00000-0-<uuid>-00001.parquet

/data/warehouse/wh/ods/orders/metadata:
00000-<uuid>.metadata.json
snap-<uuid>-1-<uuid>.avro
```

`data/` 下是 parquet 数据文件，`metadata/` 下是元数据和快照。每个文件后面还会套一层 `xl.meta`，那是 MinIO 的存储形态，正常。

三项全过，PG → SeaTunnel → Iceberg 整条链路就通了。

---

## 五、验收清单

- [ ] `kubectl -n seatunnel get pods` 里 `st-smoke`、`st-orders` 都是 `0/1 Completed`
- [ ] 冒烟作业日志里有 16 行 fake 数据
- [ ] `st-orders` 日志末尾有 `Job finished`
- [ ] REST 的 `ods/tables` 里能看到 `orders`
- [ ] `total-records` 等于 `1000`
- [ ] MinIO 的 `/data/warehouse/wh/ods/orders/` 下有 `data/` 和 `metadata/` 两个目录

---

## 六、用完要清理（可选）

```bash
# 只清作业，保留 Iceberg 表
kubectl -n seatunnel delete job st-smoke st-orders
kubectl -n seatunnel delete configmap st-smoke st-orders
```

注意：Job 不能直接重跑，同名 `apply` 会报 `field is immutable`，必须先删。

想连 Iceberg 表一起清干净（下一篇 Flink 还会写同一个 ods 库，建议清）：

```bash
IP=$(kubectl -n iceberg get svc iceberg-rest -o jsonpath='{.spec.clusterIP}')
curl -s -o /dev/null -w 'HTTP %{http_code}\n' -X DELETE \
  "http://$IP:8181/v1/namespaces/ods/tables/orders?purgeRequested=true"
curl -s "http://$IP:8181/v1/namespaces/ods/tables"; echo
```

期望：删除返回 `200`，再查是 `{"identifiers":[],"next-page-token":null}`。

`ods` 这个 namespace 留着不用删，教程 06 还要用。

---

## 附录 A：这套「补 jar + 合并」到底在做什么

**1. 为什么官方镜像不带 S3**

Iceberg 的存储层是可插拔的（`FileIO` 接口）。`iceberg-core` 只带本地文件和 HDFS 实现，`s3://` 要 `iceberg-aws` 模块，而 SeaTunnel 官方镜像为了控制体积没打进去。所以任何「SeaTunnel 写 Iceberg 到 S3/MinIO」的场景，都要自己补这个模块。

**2. 为什么不能简单丢进 lib/**

SeaTunnel 的类加载是分层的：

```
父加载器（lib/）        → 引擎、Hadoop、JDBC 驱动
子加载器（connectors/） → 各 connector 及其 shaded 依赖（含 iceberg-core）
```

`S3FileIO` 由谁加载，决定了它能不能看见 `iceberg-core` 里的接口。放 `lib/` 时父加载器先加载 `S3FileIO`，它去实现 `org.apache.iceberg.io.CredentialSupplier`——这个接口在 connector jar 里，父加载器看不到，于是 `NoClassDefFound`，外层表现为「找不到无参构造器」。

合并进 connector jar 后，`S3FileIO` 和 `iceberg-core` 在同一个加载器里，问题消失。

**3. 为什么版本必须 1.4.2**

`FileIO` 是接口，不同 Iceberg 版本的接口方法可能增减。用 1.5/1.6 的 `iceberg-aws` 去实现 1.4.2 的 `FileIO`，会报 `S3FileIO does not implement FileIO`（社区 issue #8585 卡在这里）。**版本对齐是这一整套里最容易翻车的地方。**

**4. 为什么 initContainer 每次都要跑**

合并结果是 30MB 的 jar，只能放在 `emptyDir` 里（Pod 级临时卷）。Pod 一删就没了，所以每次提交作业都要重新合并，耗时约 10 秒。要避免这个开销，就把合并结果打进自定义镜像（见附录 B）。

**5. 为什么 `s3.region` 要写两遍**

`iceberg.catalog.config` 是给 Catalog 的属性，`S3FileIO` 初始化时不一定能全部继承。`AWS_REGION` 环境变量走的是 AWS SDK 的标准 provider chain，优先级最稳。两处都写不冲突。

## 附录 B：把这套固化成镜像（进阶，本次未做）

每次合并 jar 有点啰嗦，可以做成一个派生镜像：

```dockerfile
FROM harbor:443/hub/apache/seatunnel:2.3.8
COPY iceberg-aws-1.4.2.jar /opt/seatunnel/lib/
COPY iceberg-aws-bundle-1.4.2.jar /opt/seatunnel/lib/
```

但**只做这两行是不行的**——还会撞上类加载器问题。正确做法是把合并后的 `connector-iceberg-2.3.8.jar` 直接覆盖进镜像：

```dockerfile
FROM harbor:443/hub/apache/seatunnel:2.3.8
COPY connector-iceberg-2.3.8.jar /opt/seatunnel/connectors/
```

合并后的 jar 可以从一次成功作业的 Pod 里拷出来：

```bash
kubectl -n seatunnel cp <pod>:/opt/seatunnel/connectors/connector-iceberg-2.3.8.jar ./
```

推到 Harbor 之后，本篇所有 `initContainer` 和 `hostPath` 都可以删掉。前提是 Harbor 允许 docker build（本环境 Harbor 证书缺 SAN，`docker build` 会被 TLS 校验拦住，需要先在 `/etc/docker/daemon.json` 里确认 `insecure-registries` 生效，或用 `docker pull` + `docker commit` 绕）。

## 附录 C：常见坑

**1. 报 `ClassNotFoundException: org.apache.iceberg.aws.s3.S3FileIO`**
没补 jar，或 jar 只挂在 `lib/` 却漏了 bundle。回 Step 0。

**2. 报 `S3FileIO does not implement FileIO`**
jar 版本不是 1.4.2。换回 `1.4.2`，别用最新版。

**3. 报 `Unable to load region`**
只写了 `s3.region`，没加 `AWS_REGION` 环境变量。两处都写。

**4. 报 `NoSuchMethodError: Preconditions.checkArgument`**
这是走 Hadoop S3A 的路线才会出现的 Guava 冲突（`hadoop-aws 3.1.4` 与镜像 Guava 不兼容）。**别试图用 `io-impl = HadoopFileIO` 绕过 S3FileIO**，那条路在本镜像里走不通。

**5. 表建了但 REST 里查不到**
`warehouse` 写成了 `s3://warehouse/`。必须和教程 04 的 `s3://warehouse/wh` 一致。

**6. 重跑会翻倍**
Iceberg sink 默认 `append`，同一份数据跑两次就是 2000 行。跑之前删 Job，必要时先 `DELETE .../tables/orders?purgeRequested=true`。

**7. `field is immutable`**
同名 Job 不能重复 `apply`。先 `kubectl -n seatunnel delete job st-orders`。

**8. `Jdbc` source 只给 `table` 不给 `query`**
2.3.x 的 Jdbc source 只写 `table` 时不切分，退化成单并发全表扫。写 `query` 才能并行抽数。本篇数据量小，两种都能跑，但习惯要养成。

**9. 命名空间固定为 `seatunnel`**
本集群一组件一命名空间。旧资料里那些多组件共用命名空间在本集群不存在，照抄会 `namespace not found`。

**10. `apply` 成功但 `wait` 报 `jobs.batch "xxx" not found`**
Job 的 `namespace` 和查询用的 `-n` 不一致。YAML 里写了 `namespace: seatunnel`，`kubectl apply -f` 就会建到 `seatunnel`；如果你又在 `-n default`（或别的 ns）下 `wait`，就会 NotFound。**Job 很可能已经跑完了**，用 `kubectl get job -A | grep st-` 定位真实位置，别重复提交。同名 Job 已存在时 `apply` 也不会重建（`field is immutable`），看到 `unchanged` 就说明之前那份还在。

## 附录 D：进阶可选 —— 常驻 Zeta 集群 + REST 提交（本次未实施）

**本节是规划，不是操作步骤。** 本篇正文全程用一次性 Job，下面这套没有在本集群执行过；真要用，先自己核对 chart 版本和镜像。

两个 worker 现在各 9.58 GiB 可分配，跑常驻集群有余量，这也是生产里的真实用法。

| 项目 | 现在（本篇已实施） | 进阶（未实施） |
|---|---|---|
| 形态 | 一次性 Job，`-m local` | Zeta Cluster：master 1 + worker 1，REST 提交 |
| 内存 | 每作业 512Mi 请求 / 1Gi 上限 | master 512Mi/1Gi；worker 1Gi/2Gi |
| 并发 | 1 | 2（由 worker 的 `slot` 决定） |
| 额外能力 | 无 | 多作业并行、checkpoint 断点续传、HTTP 调度接入 |

部署用 Helm 或按官方文档手工起两个 Deployment（`SEATUNNEL_ROLE=master` / `worker`）。

REST 提交：

```bash
kubectl -n seatunnel port-forward svc/seatunnel-master 5801:5801
curl -X POST http://localhost:5801/hazelcast/rest/maps/submit-job \
  -H "Content-Type: application/x-www-form-urlencoded" \
  --data-urlencode "config=$(cat orders.conf)" -d "jobId=orders-sync-001"
```

集群内调用走全称：`http://seatunnel-master.seatunnel.svc.cluster.local:5801`，DolphinScheduler 的 HTTP 任务可以直接打这个地址。

**内存账**：master 1Gi + worker 2Gi = 3Gi。和 Kafka（约 3.6Gi）同开约 6.6Gi，两个 worker 各 9.58 GiB 扛得住；再加 Flink（约 3.5Gi）就要注意分散节点。

## 附录 E：把 parquet 拿到本地看（2026-11-24 实测）

### 先搞清楚你拿的是哪个文件

MinIO 里 `warehouse/wh/ods/orders/` 下面分两类，别拿错：

| 路径 | 内容 | 大小量级 |
|---|---|---|
| `data/*.parquet` | **真正的数据**，本例 1000 行 | 几 KB ~ 几 MB |
| `metadata/*.metadata.json` | 表结构、快照、schema-id | 几 KB 文本 |
| `metadata/*.avro` | manifest，记录「有哪些 data 文件」 | 几 KB |

下载方式：MinIO 控制台（`http://192.168.40.181:30901`）点开文件 → Download，或

```bash
kubectl -n minio exec deploy/minio -- cat /data/warehouse/wh/ods/orders/data/<文件名>.parquet > /tmp/x.parquet
```

### 方式一：pyarrow（推荐，能看结构也能看数据）

```bash
python -m pip install pyarrow
```

`working/pqcat.py` 是随本篇附带的小工具，直接给路径即可：

```bash
python pqcat.py 00001-xxxx-00001.parquet        # 结构 + 前 10 行 + 统计
python pqcat.py 00001-xxxx-00001.parquet -n 50  # 看 50 行
python pqcat.py 00001-xxxx-00001.parquet --meta # 只看元数据
```

想写进 pandas 就三行：

```python
import pyarrow.parquet as pq
t = pq.read_table("00001-xxxx-00001.parquet")
df = t.to_pandas()
print(df.head())
```

### 方式二：DuckDB（想用 SQL 查，需额外装）

```bash
duckdb -c "select count(*), sum(amount) from '00001-xxxx-00001.parquet'"
```

DuckDB 也能直连 `s3://`（`INSTALL httpfs; SET s3_endpoint=...`），但要多配一遍 S3 参数。

### 方式三：等 Spark / Trino 就位

教程 07 的 Spark、08 的 Trino 起来之后，直接 `select * from iceberg.ods.orders` 就行，不用下载文件。**本地看文件只适合临时排查**，正式查询永远走 SQL 引擎。

### 本例文件的实测内容（可作为你对账的基准）

| 项 | 值 |
|---|---|
| 行数 | **1000**（与 REST 的 `total-records` 一致） |
| 列 | `id int64` / `user_id int64` / `amount decimal(10,2)` / `dt date` |
| 写入器 | `parquet-mr 1.13.1`，Iceberg schema 写在文件 metadata 里 |
| 压缩 | **ZSTD**，未压缩 18,255B → 落盘 5.7KB |
| 编码 | `user_id`、`dt` 走字典编码（只有 100 / 7 个不同值），所以压得特别狠 |

**5.7KB 不是文件损坏**：1000 行里有 900 多个重复的 `user_id` 和只有 7 个日期，字典编码 + ZSTD 之后就这么小。判断文件对不对，看**行数和 schema**，不要看体积。

### 一个容易混淆的点

这个 `.parquet` 文件里也带着一份 `iceberg.schema` 元数据（`PARQUET:field_id` 1~4），所以用 pyarrow 也能直接看到 Iceberg 的字段 id。但它只是**单个数据文件**，不包含表的历史快照——`select ... as of` 那种时间旅行必须走 catalog，光有文件做不到。
