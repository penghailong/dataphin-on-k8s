# 教程04：Iceberg 湖表格式与 REST Catalog

> 本篇所有命令都在 master 节点 `192.168.40.180` 上执行，镜像全部来自自建 Harbor。
> 本篇做两件事：把 **Iceberg REST Catalog** 装起来，再用 REST 接口**建出一张真实的表**来证明整条链通了。用 Spark/Trino 写数据、跑 SQL 是教程 07/08 的事。

## 怎么读这篇文档

| 你看到的内容 | 含义 |
|---|---|
| `bash` 命令块 | 直接复制粘贴执行，按顺序从上到下 |
| 「期望输出」代码块 | 用来判断这步有没有成功，关键行对上即可 |
| 带【本环境】的段落 | 只对这套集群成立，换环境要改 |
| 文末附录 | 原理、坑、实操记录。**第一次做可以完全跳过** |

---

## 一、它是什么（30 秒）

Iceberg 是**表格式**，不是存储引擎也不是计算引擎。它在 MinIO 上的 Parquet 文件外面套了一层"表"的定义：schema、分区、快照、ACID 事务。有了这层，Spark、Trino、Flink 才能同时安全地读同一批文件——这是湖仓一体的地基。

一个 Iceberg 表在磁盘上长这样：

```
s3://warehouse/wh/demo/orders/
├── data/         ← 真正的数据，Parquet 文件
└── metadata/     ← 表结构、快照列表、清单文件（Manifest）
```

它靠三样东西运转：

| 角色 | 干什么 | 本平台用谁 |
|---|---|---|
| 数据文件 | 存行数据 | MinIO（教程 01） |
| 元数据文件 | 记录 schema / 快照 / 清单 | MinIO（和 data 放一起） |
| **Catalog** | 记录「表名 → 当前元数据文件」的映射 | **REST Catalog**，后端存 PostgreSQL（教程 02） |

**为什么要有 Catalog**：多个引擎并发写同一张表时，必须有唯一权威记录"现在哪份元数据是最新的"，否则互相覆盖。REST Catalog 就是把这个权威做成了一个 HTTP 服务，谁都能连、协议统一。

## 二、动手前确认三件事

```bash
kubectl -n minio get pod
```

期望：`minio-xxxx 1/1 Running`。没跑就先回教程 01。

```bash
kubectl -n postgresql get pod
kubectl -n postgresql exec pg-postgresql-0 -- \
  psql -U postgres -tAc "select datname from pg_database where datname='iceberg_catalog'"
```

期望：Pod `1/1 Running`，且第二条输出 `iceberg_catalog`。

【本环境】**这两条不通过就别往下做。** 常见情况：`kubectl -n postgresql get pod` 报 `No resources found`，说明 PG 被删了（清理实验时容易连命名空间一起删），回教程 02 的 Step 1~7 重装一遍，库和账号会自动建好。

```bash
curl -sk -u admin:Harbor12345 \
  "https://192.168.40.132/api/v2.0/projects/hub/repositories/tabulario%252Ficeberg-rest/artifacts?page_size=5&with_tag=true" \
  | grep -o '"name":"[^"]*"'
```

期望输出里有 `"name":"1.6.0"`（镜像 259 MB）。

---

## 三、操作步骤

### Step 1 建命名空间

```bash
kubectl create ns iceberg
```

期望输出：`namespace/iceberg created`。

### Step 2 写清单文件

```bash
cat > /tmp/iceberg-rest.yaml <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: iceberg-rest
  namespace: iceberg
spec:
  replicas: 1
  selector:
    matchLabels: {app: iceberg-rest}
  template:
    metadata:
      labels: {app: iceberg-rest}
    spec:
      containers:
        - name: rest
          image: harbor:443/hub/tabulario/iceberg-rest:1.6.0
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 8181
          env:
            # ── Catalog 本体：元数据存 PG 的 iceberg_catalog 库 ──
            - name: CATALOG_URI
              value: jdbc:postgresql://pg-postgresql.postgresql.svc.cluster.local:5432/iceberg_catalog
            - name: CATALOG_JDBC_USER
              value: iceberg
            - name: CATALOG_JDBC_PASSWORD
              value: ice@2026
            # ── 仓库位置：s3://<桶>/<前缀> ──
            - name: CATALOG_WAREHOUSE
              value: s3://warehouse/wh
            - name: CATALOG_IO__IMPL
              value: org.apache.iceberg.aws.s3.S3FileIO
            - name: CATALOG_S3_ENDPOINT
              value: http://minio.minio.svc.cluster.local:9000
            - name: CATALOG_S3_PATH__STYLE__ACCESS
              value: "true"
            - name: AWS_ACCESS_KEY_ID
              value: admin
            - name: AWS_SECRET_ACCESS_KEY
              value: minio12345
            - name: AWS_REGION
              value: us-east-1
          resources:
            requests: {cpu: 200m, memory: 512Mi}
            limits:   {memory: 1Gi}
          readinessProbe:
            httpGet: {path: /v1/config, port: 8181}
            initialDelaySeconds: 10
            periodSeconds: 5
            timeoutSeconds: 3
---
apiVersion: v1
kind: Service
metadata:
  name: iceberg-rest
  namespace: iceberg
spec:
  type: ClusterIP
  selector: {app: iceberg-rest}
  ports:
    - name: http
      port: 8181
      targetPort: 8181
YAML
```

期望输出：无。`wc -l /tmp/iceberg-rest.yaml` 应该是 60 行左右。

变量名的规律（这条必须记住，配错一个字就会静默失效）：镜像里是 `java -jar` 直接启动，**没有启动脚本**，所有配置都靠 `CATALOG_` 前缀的环境变量注入。规则是：

| 环境变量里写 | 变成属性名 | 说明 |
|---|---|---|
| `_`（单下划线） | `.`（点） | 分隔层级 |
| `__`（双下划线） | `-`（连字符） | 表示键名内部的横杠 |

对照着看就清楚了：

```
CATALOG_WAREHOUSE              → warehouse                ✓
CATALOG_IO__IMPL               → io-impl                  ✓
CATALOG_S3_ENDPOINT            → s3.endpoint              ✓
CATALOG_JDBC_USER              → jdbc.user                ✓
CATALOG_S3_PATH__STYLE__ACCESS → s3.path-style-access     ✓ 正确写法
CATALOG_S3_PATH_STYLE_ACCESS   → s3.path.style.access     ✗ 错！多出两个点，S3FileIO 不认
```

最后一行的区别就是本篇最容易踩的坑：写错不会报错，环境变量照样注入，只是**属性名对不上、被静默忽略**，直到建表时才以 `UnknownHostException: warehouse.minio...` 的形式爆出来（详见附录 B 第 1 条）。

### Step 3 部署

```bash
kubectl apply -f /tmp/iceberg-rest.yaml
kubectl -n iceberg wait --for=condition=Ready pod -l app=iceberg-rest --timeout=180s
```

期望输出：

```
deployment.apps/iceberg-rest created
service/iceberg-rest created
pod/iceberg-rest-xxxxxxxxx-xxxxx condition met
```

### Step 4 看日志确认连上了 PG

```bash
kubectl -n iceberg logs deploy/iceberg-rest --tail=20
```

期望看到 Jetty 启动完成的字样，**没有** `SQLException` / `Connection refused` / `Access denied`。出现这三类错误说明 PG 地址、库名或密码不对，回 Step 2 对一遍。

### Step 5 验证 REST 接口活着

用一次性 busybox 在集群内请求（避免 port-forward 占终端）：

```bash
kubectl -n iceberg run probe --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 \
  --command -- wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/config
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/probe --timeout=90s
kubectl -n iceberg logs probe
kubectl -n iceberg delete pod probe
```

期望输出就这一个空对象（实测如此）：

```json
{"defaults":{},"overrides":{}}
```

**看到空对象是正常的，不要以为配错了。** `/v1/config` 返回的是「服务端要下发给客户端的默认/覆盖配置」，tabulario 这个镜像不把 catalog 自身属性放进去，所以恒为空。它只能证明一件事：**HTTP 服务活着、端口通了**（这也是 Deployment 就绪探针用的同一个接口）。

「配置到底注入成功没有」这篇不靠它判断——靠 Step 7 建表。因为属性名写错时环境变量照样注入、Pod 照样 Running，只有真正读写 S3 才会暴露。

### Step 6 建一个命名空间（namespace）

Iceberg 的 namespace 相当于 Hive 的 database：

```bash
kubectl -n iceberg run ns-create --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 --command -- \
  sh -c 'B=$(wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces); if echo "$B" | grep -q demo; then echo "STATUS: namespace demo 已存在，跳过创建"; else wget -qO- --header="Content-Type: application/json" --post-data="{\"namespace\":[\"demo\"]}" http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces; fi'
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/ns-create --timeout=90s
kubectl -n iceberg logs ns-create
kubectl -n iceberg delete pod ns-create
```

这条命令是**幂等**的：先查一遍，已经有了就打一行提示跳过，没有才发 POST。所以重跑这篇不会卡住。

期望输出**两种都算成功**：

第一次建，回显刚建的 namespace，`location` 是它的默认存储位置：

```json
{"namespace":["demo"],"properties":{"location":"s3://warehouse/wh/demo"}}
```

之前建过（重跑教程时就是这种）：

```
STATUS: namespace demo 已存在，跳过创建
```

**为什么不能直接发 POST**：namespace 已存在时 REST 返回 409，`wget` 退出码非 0，Pod 变成 `Failed`，上面那条 `wait --for=...=Succeeded` 就会死等 90 秒然后超时报错。这是重跑教程最常见的卡点，附录 F 有完整说明。

再确认它真的进去了：

```bash
kubectl -n iceberg run ns-list --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 --command -- \
  wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/ns-list --timeout=90s
kubectl -n iceberg logs ns-list
kubectl -n iceberg delete pod ns-list
```

期望输出：

```json
{"namespaces":[["demo"]],"next-page-token":null}
```

### Step 7 建一张表（本篇最关键的验收）

**这一步不能跳过。** 前面几步只证明「服务活着 + 元数据能写进 PG」，而建表会真正把 `metadata.json` 写到 MinIO —— 只有它才能验证 path-style、S3 凭据、warehouse 路径这几项到底配对没有。

```bash
kubectl -n iceberg run tb-create --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 --command -- \
  sh -c 'B=$(wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces/demo/tables); if echo "$B" | grep -q t_probe; then echo "STATUS: 表 t_probe 已存在，跳过创建"; else wget -qO- --header="Content-Type: application/json" --post-data="{\"name\":\"t_probe\",\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[{\"id\":1,\"name\":\"id\",\"required\":false,\"type\":\"long\"}]},\"partition-spec\":{\"spec-id\":0,\"fields\":[]},\"write-order\":{\"order-id\":0,\"fields\":[]},\"stage-create\":false,\"properties\":{}}" http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces/demo/tables; fi'
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/tb-create --timeout=90s
kubectl -n iceberg logs tb-create
kubectl -n iceberg delete pod tb-create
```

和上一步一样做了幂等保护：已经建过就打一行提示，不会因为 409 卡在 `wait`。

首次建表时，期望输出的**开头**长这样（后面还有一大段 schema/snapshots 字段，正常）：

```json
{"metadata-location":"s3://warehouse/wh/demo/t_probe/metadata/00000-<uuid>.metadata.json",
 "metadata":{"format-version":2,"table-uuid":"<uuid>","location":"s3://warehouse/wh/demo/t_probe", ...}}
```

只要看到 `metadata-location` 这一行，就说明「REST → Catalog → PG 登记 → MinIO 落文件」整条链通了。

重跑这篇时这里会输出 `STATUS: 表 t_probe 已存在，跳过创建`——**这一步你就没验到东西**。想重新验证写 S3 的完整链路，先把表删掉再跑一遍，删表命令见附录 F。

如果这里返回 HTTP 500 且错误里有 `UnknownHostException: warehouse.minio.minio.svc.cluster.local`，就是 path-style 没生效 —— 回到 Step 2 检查变量名是不是写成了单下划线（`CATALOG_S3_PATH_STYLE_ACCESS` 是错的，必须 `CATALOG_S3_PATH__STYLE__ACCESS`）。

再列一次表确认它登记进去了：

```bash
kubectl -n iceberg run tb-list --restart=Never \
  --image=harbor:443/hub/library/busybox:1.36 --command -- \
  wget -qO- http://iceberg-rest.iceberg.svc.cluster.local:8181/v1/namespaces/demo/tables
kubectl -n iceberg wait --for=jsonpath='{.status.phase}'=Succeeded pod/tb-list --timeout=90s
kubectl -n iceberg logs tb-list
kubectl -n iceberg delete pod tb-list
```

期望输出：

```json
{"identifiers":[{"namespace":["demo"],"name":"t_probe"}],"next-page-token":null}
```

### Step 8 回 PG 里看 Catalog 自己建的表

```bash
kubectl -n postgresql exec pg-postgresql-0 -- \
  psql -U postgres -d iceberg_catalog -c "\dt"
```

期望输出包含两张表（Catalog 首次启动时自动初始化）：

```
 Schema |              Name              | Type  |  Owner
--------+--------------------------------+-------+----------
 public | iceberg_namespace_properties   | table | iceberg
 public | iceberg_tables                 | table | iceberg
```

Step 7 建表之后，再看看里面到底存了什么：

```bash
kubectl -n postgresql exec pg-postgresql-0 -- \
  psql -U postgres -d iceberg_catalog -c "select catalog_name, table_namespace, table_name, metadata_location from iceberg_tables;"
```

期望输出（`catalog_name` 固定是 `rest_backend`，这是 tabulario 镜像内置的 catalog 名，不是你起的）：

```
 catalog_name | table_namespace | table_name |                                        metadata_location
--------------+-----------------+------------+------------------------------------------------------------------------------------------
 rest_backend | demo            | t_probe    | s3://warehouse/wh/demo/t_probe/metadata/00000-<uuid>.metadata.json
(1 row)
```

这一行就是「Iceberg 表的身份证」：PG 里存元数据指针，真正的表结构存在那个 `metadata.json` 里（在 MinIO 上）。**这就是 Iceberg 和传统数据库最大的不同**—— catalog 只记「表在哪」，不存表本身。

到这里本篇就完整了：一个能用的 REST Catalog + 一张真实建出来的表。

---

## 四、验收清单

```bash
kubectl -n iceberg get deploy,pod,svc
```

逐项打勾：

- [ ] `deploy/iceberg-rest` 是 `1/1`
- [ ] `svc/iceberg-rest` 有 ClusterIP，端口 8181
- [ ] Step 4 日志里没有 SQL 异常
- [ ] Step 5 `/v1/config` 返回 JSON（**是 `{}` 也正常**，只要求接口通）
- [ ] Step 6 `GET /v1/namespaces` 返回里有 `"demo"`
- [ ] **Step 7 建表返回了 `metadata-location`**（最关键的一项）
- [ ] Step 7 `GET /v1/namespaces/demo/tables` 里能看到 `t_probe`
- [ ] Step 8 PG 里有 `iceberg_tables`、`iceberg_namespace_properties` 两张表
- [ ] Step 8 `select` 能查到 `catalog_name=rest_backend`、`table_name=t_probe` 那一行

想再确认文件真的落盘了，去 MinIO 看一眼（可选）：

```bash
kubectl -n minio exec deploy/minio -- sh -c "ls -R /data/warehouse/wh/demo"
```

期望能看到 `t_probe/metadata/00000-<uuid>.metadata.json/xl.meta`（MinIO 的存储形态是「对象名当目录、里面放 `xl.meta`」，不是普通文件，这是正常的）。

## 五、用完要清理（可选）

```bash
kubectl delete -f /tmp/iceberg-rest.yaml
kubectl delete ns iceberg
```

Catalog 本身不存数据，删了不丢东西；`iceberg_catalog` 库里那两张表和 MinIO 上的文件都会留着，下次装回来就还在。

---

## 附录 A：REST Catalog 到底解决了什么

不用 REST Catalog 也能玩 Iceberg：Spark 配一个 `hadoop` 类型 catalog，直接让元数据文件落在 S3 上。学习单机够用，但有两个硬伤：

1. **并发写冲突**：两个引擎同时提交，靠文件系统原子性互相覆盖，容易出"表指向了不存在的元数据"这种事故。
2. **每换一个引擎都要重配一遍**：Spark 配一套、Trino 配一套、Flink 再配一套，参数还不完全一样。

REST Catalog 把这两件事收口：所有引擎都只说一种协议（Iceberg REST Spec），Catalog 服务自己去 PG 里做事务、做版本推进。

JDBC 后端（我们的 PostgreSQL）在 Iceberg 里是最简单可靠的选择：库表结构固定两张、事务靠 PG 保证。规模再大可以换 Hive Metastore 或 Nessie，但那属于另一个话题。

## 附录 B：常见坑

1. **MinIO 必须开 path-style，而且变量名必须写双下划线**（本篇最大的坑，实测踩过）

   正确：`CATALOG_S3_PATH__STYLE__ACCESS=true` → 属性 `s3.path-style-access`
   错误：`CATALOG_S3_PATH_STYLE_ACCESS=true` → 属性 `s3.path.style.access`，被打包工具原样塞进去，S3FileIO 认不出这个键，**静默忽略**

   写错时的表现很有迷惑性：Pod 正常 Running、`/v1/config` 正常返回、建 namespace 也成功（namespace 只写 PG 不碰 S3），**只有在 Step 7 建表时才炸**：

   ```
   HTTP 500  SdkClientException
   Caused by: java.net.UnknownHostException: warehouse.minio.minio.svc.cluster.local
   ```

   看到 `warehouse.<你的 endpoint 主机名>` 这种把桶名拼到域名前面的地址，就是它按 virtual-host 风格在访问，100% 是 path-style 没生效。MinIO 只支持 path-style，不支持虚拟主机风格。

   记忆法：**点代表层级、横杠代表单词内连接**，横杠在环境变量里只能用 `__` 表达。

2. **`CATALOG_WAREHOUSE` 是「桶 + 前缀」，不是纯桶名**
   `s3://warehouse/wh` 表示桶 `warehouse` 下的 `wh/` 前缀。写成 `s3://warehouse/wh/`（末尾斜杠）一般也能用，但建表时会变成 `wh//demo/...` 的双斜杠，看着难受。

3. **`io-impl` 不配也能跑，但行为不确定**
   Iceberg 会按 URI scheme 猜 FileIO，`s3://` 通常猜对。显式写 `org.apache.iceberg.aws.s3.S3FileIO` 是为了避免版本差异带来的意外。

4. **Catalog 的两张表是自动建的，但需要 `iceberg` 用户有建表权限**
   我们的 `iceberg_catalog` 库 owner 就是 `iceberg`，所以没问题。如果换了只读账号，启动会报 `permission denied for schema public`。

5. **PG 密码改了 Catalog 不会自动跟着变**
   密码在 Deployment 的 env 里写死了，改 PG 密码后必须 `kubectl -n iceberg set env deploy/iceberg-rest CATALOG_JDBC_PASSWORD=新密码` 再等滚动重启。

6. **端口 8181 是镜像固定暴露的**
   镜像里 `EXPOSE 8181/tcp`，CMD 是 `java -jar iceberg-rest-image-all.jar`，没有启动脚本可改端口参数——要换端口只能加 `CATALOG_HTTP_PORT` 这类变量（1.6.0 支持有限），学习版不建议改。

7. **`/v1/config` 返回空对象是正常的，别拿它判断配置对不对**
   这个接口是给客户端拿「服务端下发的 defaults/overrides」用的，tabulario 镜像不把 catalog 自身属性放进去，所以恒为 `{"defaults":{},"overrides":{}}`。它只能证明 HTTP 服务和端口通了。
   判断配置是否真生效，唯一可靠的办法是 **Step 7 建一张表**——要写 S3 的动作才会把 path-style、凭据、warehouse 路径全部验证到。

8. **`catalog_name` 是 `rest_backend`，不是你起的名字**
   查 PG 时会看到这个值。它是 tabulario 镜像里内置的 catalog 标识，写死在镜像里，不影响使用，只是别以为建错了。

9. **重跑本教程会撞 409，而且这类 shell 写法有三个实测坑**（2026-11-23 踩过）

   namespace 或表已存在时，POST 返回 409，`wget` 退出码非 0 → Pod 变 `Failed` → `wait --for=...=Succeeded` 死等 90 秒后超时。所以 Step 6 / Step 7 都写成了「先查再建」的幂等形式。写这类命令时：

   - **`cmd | grep -q X && echo "已存在" || wget POST` 会同时执行两个分支**。实测出现过「日志打印已存在、同时把表建出来了」的结果。必须改成显式 `if ... then ... else ... fi`。
   - **`sh -c` 里不要写多行**。把 `B=$(wget ...)` 和 `if` 分两行传给 `kubectl run -- sh -c`，分支判断同样会出错。**整个脚本压成一行**，用 `;` 分隔。
   - **检索词要足够独特**。`grep -q demo` 这类短词容易误命中，用完整标识符（如 `t_probe`）更稳妥。

   这些不是 K8S 或 Iceberg 的问题，是 shell 与 `kubectl run` 传参的细节，但足以让「看起来严谨」的命令在重跑时卡住。

## 附录 C：下一步用引擎建表（本篇不执行）

教程 07（Spark）和 08（Trino）会用下面这种方式连上来。这里先放出来，方便你对照理解 Catalog 的地址为什么这么写：

```properties
# Spark（教程 07）
spark.sql.catalog.warehouse=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.warehouse.type=rest
spark.sql.catalog.warehouse.uri=http://iceberg-rest.iceberg.svc.cluster.local:8181
spark.sql.catalog.warehouse.warehouse=s3://warehouse/wh
spark.sql.catalog.warehouse.io-impl=org.apache.iceberg.aws.s3.S3FileIO
spark.sql.catalog.warehouse.s3.endpoint=http://minio.minio.svc.cluster.local:9000
spark.sql.catalog.warehouse.s3.path-style-access=true
```

```properties
# Trino（教程 08，catalog 配置文件 iceberg.properties）
connector.name=iceberg
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://iceberg-rest.iceberg.svc.cluster.local:8181
iceberg.rest-catalog.warehouse=s3://warehouse/wh
fs.native-s3.enabled=true
s3.endpoint=http://minio.minio.svc.cluster.local:9000
s3.path-style-access=true
s3.region=us-east-1
s3.aws-access-key=admin
s3.aws-secret-key=minio12345
```

两个要点：**引擎侧不需要配 PG**（元数据由 Catalog 代理），但**必须自己配 S3**（数据文件是引擎直接读写的）。这是初学者最容易绕晕的地方。

## 附录 D：官方文档与排障入口

- Iceberg 官方文档：https://iceberg.apache.org/docs/latest/
- REST Catalog 规范：https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml
- JDBC Catalog：https://iceberg.apache.org/docs/latest/jdbc/
- 排障三连：

```bash
kubectl -n iceberg logs deploy/iceberg-rest --tail=50        # 看 SQL / S3 异常
kubectl -n iceberg describe pod -l app=iceberg-rest          # 看探针失败原因
kubectl -n postgresql exec pg-postgresql-0 -- psql -U postgres -d iceberg_catalog -c "\dt"
```

## 附录 E：本次实操记录（2026-11-18）

| 项目 | 实测值 |
|---|---|
| 镜像 | `harbor:443/hub/tabulario/iceberg-rest:1.6.0`（259 MB） |
| 镜像形态 | `EXPOSE 8181/tcp`，`CMD java -jar iceberg-rest-image-all.jar`，无启动脚本 |
| 配置注入方式 | 仅靠 `CATALOG_` 前缀环境变量（`_`→`.`，`__`→`-`） |
| 依赖 | MinIO `warehouse` 桶（已存在）、PG `iceberg_catalog` 库 + `iceberg/ice@2026` |
| 本篇状态 | **已完整实跑验证（2026-11-18 20:00），验证后环境已清理还原** |

实测经过（2026-11-18 19:35~20:05）：

1. 按原文清单部署 → Pod 1/1 Running 在 `xianchaonode1`，`/v1/config` 返回 `{"defaults":{},"overrides":{}}`
2. 建 namespace `demo` → HTTP 200，返回 `location: s3://warehouse/wh/demo`；PG 里随即出现 `iceberg_tables`、`iceberg_namespace_properties`（证明 JdbcCatalog 自动生效，无需显式配 `catalog-impl`，只要 `CATALOG_URI` 是 `jdbc:` 开头）
3. **建表失败**：HTTP 500，`UnknownHostException: warehouse.minio.minio.svc.cluster.local`
   → 定位为 `CATALOG_S3_PATH_STYLE_ACCESS` 被解析成 `s3.path.style.access`（多了两个点），S3FileIO 不认
4. 改为 `CATALOG_S3_PATH__STYLE__ACCESS` 后重新部署 → 建表 HTTP 200，返回 `metadata-location: s3://warehouse/wh/demo/t_probe/metadata/00000-...metadata.json`
5. 三处交叉验证全部一致：
   - MinIO：`/data/warehouse/wh/demo/t_probe/metadata/00000-...metadata.json/xl.meta`（1331 字节）
   - PG：`iceberg_tables` 一行，`catalog_name=rest_backend`、`metadata_location` 指向上面那个文件
   - REST：`GET /v1/namespaces/demo/tables` 返回 `t_probe`
6. 验证完已清理：删 `iceberg` 命名空间、TRUNCATE PG 两张 catalog 表、删 MinIO 的 `wh/demo` 目录 → 环境回到「未部署」状态，你从 Step 1 开始做和从零装完全一致

| 关键差异（原稿 → 修正后） | 说明 |
|---|---|
| `CATALOG_S3_PATH_STYLE_ACCESS` → `CATALOG_S3_PATH__STYLE__ACCESS` | 原稿这条是错的，会让建表 100% 失败 |
| `/v1/config` 期望 `overrides.warehouse` → 期望空对象 `{}` | 原稿的期望输出与镜像实际行为不符，会让人误判为失败 |
| 建表从「教程 07/08 才做」→ 提为 Step 7 | 只有建表能验证 path-style，留在后面等于把坑推迟 |

## 附录 F：重跑本教程怎么清场（2026-11-23 补充）

Step 6 / Step 7 现在都是幂等的，重跑不会卡。但幂等的代价是「已经建过就跳过」，你会看不到真正建表时那行 `metadata-location`。想完整重验一遍，按下面三步清场。

**第 1 步：拿到 REST 服务的 ClusterIP**

```bash
IP=$(kubectl -n iceberg get svc iceberg-rest -o jsonpath='{.spec.clusterIP}'); echo $IP
```

**第 2 步：删表（连 MinIO 数据一起删）**

busybox 的 wget 不支持 `--method`，发不了 DELETE，所以这一步在 master 上用 curl：

```bash
curl -s -o /dev/null -w 'HTTP %{http_code}\n' -X DELETE \
  "http://$IP:8181/v1/namespaces/demo/tables/t_probe?purgeRequested=true"
```

`purgeRequested=true` 才会把 `s3://warehouse/wh/demo/t_probe/` 下的数据文件一起删掉。

**第 3 步：确认清干净**

```bash
curl -s "http://$IP:8181/v1/namespaces/demo/tables"; echo
```

期望输出：

```json
{"identifiers":[],"next-page-token":null}
```

**两个注意点**：

- DELETE 有时返回 `HTTP 404`，但表其实已经删掉了（purge 阶段对象已不存在）。**以第 3 步的列表结果为准**，不要被状态码误导。
- namespace 不用删。留着不影响重跑，反而少一步。

想连 Catalog 元数据一起清成「一片空白」，走附录 E 里的 `TRUNCATE` 两张 catalog 表 + 删 MinIO 目录那套做法。

## 附录 G：从本地电脑连 REST Catalog（2026-11-23 已实施）

### 第一件事：它是 API，不是数据库

REST Catalog 是一套 HTTP/JSON 接口，不是 JDBC 协议。所以 **DBeaver / Navicat 这类数据库客户端直连不了**，能连的是「会发 HTTP 请求」的客户端。而且它只管元数据，不管数据——数据在 MinIO 上，是另一条链路：

| 链路 | 地址 | 少了它会怎样 |
|---|---|---|
| 元数据 | `iceberg-rest:8181` | 连表名都看不到 |
| 数据 | `minio:30900` | 能看到表结构和 `metadata-location`，但读不出内容 |

### 第二件事：把 8181 暴露到本机

正文 Step 2 的 Service 是 ClusterIP，只在集群内可达。改成 NodePort（和教程 02 附录 F 里 PG 的做法完全一致）：

```bash
kubectl -n iceberg patch svc iceberg-rest \
  -p '{"spec":{"type":"NodePort","ports":[{"name":"http","port":8181,"targetPort":8181,"nodePort":30818}]}}'
```

```bash
kubectl -n iceberg get svc iceberg-rest
```

期望输出：

```
NAME           TYPE       CLUSTER-IP       EXTERNAL-IP   PORT(S)          AGE
iceberg-rest   NodePort   10.111.139.108   <none>        8181:30818/TCP   4d
```

本机验证（三个节点任选，NodePort 三节点同时监听）：

```bash
curl -s -w '\nHTTP %{http_code}\n' http://192.168.40.181:30818/v1/namespaces
curl -s -o /dev/null -w 'minio: HTTP %{http_code}\n' http://192.168.40.181:30900/minio/health/live
```

两条都返回 200 才算打通。`/v1/config` 返回 `{"defaults":{},"overrides":{}}` 是正常的（镜像里没有默认配置）。

### 第三件事：用 Postman 调

**必须用 Postman 桌面版**，网页版访问不了内网 `http://192.168.x.x`（浏览器跨域 + 非 https 限制）。

手工建请求也行，路径固定以 `/v1` 开头，`Content-Type: application/json` 必须手动加：

| 方法 | 路径 | Body | 正常返回 |
|---|---|---|---|
| GET | `/v1/namespaces` | — | `{"namespaces":[["demo"]]}` |
| POST | `/v1/namespaces` | `{"namespace":["demo"]}` | 200；已存在则 **409** |
| GET | `/v1/namespaces/demo/tables` | — | `{"identifiers":[],...}` |
| POST | `/v1/namespaces/demo/tables` | 用 Step 7 那段建表 JSON | 200 + `metadata-location` |
| GET | `/v1/namespaces/demo/tables/t_probe` | — | 完整 metadata |
| DELETE | `/v1/namespaces/demo/tables/t_probe?purgeRequested=true` | — | **200**，或 404（已删） |

本目录外已生成一份可直接导入的 collection：`working/iceberg-rest.postman_collection.json`（8 个请求，已按上面清单实测通过）。Postman → Import → File 选它即可，变量 `baseUrl` / `minioUrl` 改成你的节点 IP。

### 第四件事：用 PyIceberg 读数据（Postman 做不到的部分）

Postman 看不到 parquet 内容，要读数据得用代码。本地 Python 环境：

```bash
pip install "pyiceberg[s3fs]" pandas pyarrow
```

```python
import os
from pyiceberg.catalog import load_catalog

catalog = load_catalog("demo", **{
    "type": "rest",
    "uri": "http://192.168.40.180:30818",
    "warehouse": "s3://warehouse/wh",
    "s3.endpoint": "http://192.168.40.180:30900",
    "s3.access-key-id": os.environ["MINIO_USER"],
    "s3.secret-access-key": os.environ["MINIO_PASS"],
    "s3.path-style-access": "true",
    "s3.region": "us-east-1",
})

print(catalog.list_namespaces())
t = catalog.load_table("demo.orders")
print(t.schema())
print(t.scan().to_arrow().to_pandas().head())
```

### 五个坑（都是本篇已经踩过的）

1. **`s3.endpoint` 必须写节点 IP**，不能写 `minio.minio.svc.cluster.local`——本地解析不了这个名字。
2. **`s3.path-style-access` 必须为 `true`**，和正文 Step 2 那个双下划线 env 是同一件事，换到客户端侧又配一次。
3. **`s3.region` 随便填但必须填**（MinIO 不校验），留空会报签名错误。
4. **建 namespace / 建表返回 409 是「已存在」**，不是错误；建表 body 里 `stage-create` 必须显式 `false`。
5. **正文 YAML 重新 apply 会把 Service 改回 ClusterIP**，届时附录 G 的 patch 要重跑一次。

### 三个方案的取舍

| 方式 | 不碰集群 | 长期可用 | 适合 |
|---|---|---|---|
| NodePort 30818（本篇采用） | ❌ 要 patch | ✅ | 反复调试、Postman 收藏 |
| `ssh -L 8181:10.111.139.108:8181 root@192.168.40.180` | ✅ | ❌ 会话关闭即失效 | 临时看一眼 |
| Ingress（教程 00 的 30280） | ❌ 要写 Ingress | ✅ | 想统一域名入口 |
