# 教程02：PostgreSQL 元数据库

> 本篇所有命令都在 master 节点 `192.168.40.180` 上执行，镜像全部来自自建 Harbor。

## 怎么读这篇文档

| 你看到的内容 | 含义 |
|---|---|
| `bash` 命令块 | 直接复制粘贴执行，按顺序从上到下 |
| 「期望输出」代码块 | 用来判断这步有没有成功，文字不必一模一样，关键行对上即可 |
| 带【本环境】的段落 | 只对这套集群（3 节点 amd64、Harbor 在 192.168.40.132）成立，换环境要改 |
| 文末附录 | 原理、坑、实操记录。**第一次做可以完全跳过** |

---

## 一、它是什么（30 秒）

PostgreSQL 是这套数据栈的「账本」。它不存业务数据，只存**各组件的元数据**：

| 谁在用 | 存什么 | 用哪个库/账号 |
|---|---|---|
| Iceberg REST Catalog（教程 04） | 表名、schema、快照指针 | 库 `iceberg_catalog`，账号 `iceberg` |
| SeaTunnel（教程 05） | 示例业务表 `orders` | 库 `platform`，账号 `platform` |
| DolphinScheduler（教程 11） | 工作流定义、调度记录 | 库 `dolphinscheduler`，账号 `dolphin` |

三个概念就够用了：

- **实例（instance）**：一个跑着的 PG 进程，本教程只起一个。
- **数据库（database）**：实例内部的隔离单位，建好之后不能跨库 join。
- **用户/角色（role）**：PG 里用户和角色是同一个东西，`CREATE USER` 等价于 `CREATE ROLE ... LOGIN`。

---

## 二、动手前先确认两件事

```bash
kubectl get nodes -o wide
kubectl get sc
```

期望看到：3 个节点 `Ready`，StorageClass 里有 `local-path (default)`。没有 `local-path` 就先回教程 00 的「阶段 0」做完再来。

再确认镜像已经在 Harbor 里：

```bash
curl -sk -u admin:Harbor12345 \
  "https://192.168.40.132/api/v2.0/projects/hub/repositories/library%252Fpostgres/artifacts?page_size=5" \
  | grep -o '"name":"[^"]*"'
```

期望输出：

```
"name":"15.6"
```

【本环境】Harbor 上这个镜像是 `harbor:443/hub/library/postgres:15.6`，151 MB。**必须带 `:443`**，原因见附录 A。

---

## 三、操作步骤

### Step 1 建命名空间

```bash
kubectl create ns postgresql
```

期望输出：`namespace/postgresql created`。已存在会报 `AlreadyExists`，可以忽略。

### Step 2 把密码放进 Secret

```bash
kubectl -n postgresql create secret generic pg-secret \
  --from-literal=POSTGRES_PASSWORD='wo307044'
```

期望输出：`secret/pg-secret created`。

放在 Secret 里而不是直接写进 YAML，是因为后面所有清单都通过 `secretKeyRef` 引用它，改密码只改一处。

### Step 3 写清单文件

```bash
cat > /tmp/pg.yaml <<'YAML'
apiVersion: v1
kind: Service
metadata:
  name: pg-postgresql
  namespace: postgresql
spec:
  type: ClusterIP
  selector:
    app: pg-postgresql
  ports:
    - name: tcp-pg
      port: 5432
      targetPort: 5432
---
apiVersion: v1
kind: Service
metadata:
  name: pg-headless          # StatefulSet 的“户籍”Service，必须无头
  namespace: postgresql
spec:
  clusterIP: None
  selector:
    app: pg-postgresql
  ports:
    - name: tcp-pg
      port: 5432
      targetPort: 5432
---
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: pg-postgresql
  namespace: postgresql
spec:
  serviceName: pg-headless
  replicas: 1
  selector:
    matchLabels:
      app: pg-postgresql
  template:
    metadata:
      labels:
        app: pg-postgresql
    spec:
      containers:
        - name: postgresql
          image: harbor:443/hub/library/postgres:15.6
          imagePullPolicy: IfNotPresent
          ports:
            - name: tcp-pg
              containerPort: 5432
          env:
            - name: POSTGRES_USER
              value: postgres
            - name: POSTGRES_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: pg-secret
                  key: POSTGRES_PASSWORD
            - name: PGDATA
              value: /var/lib/postgresql/data/pgdata   # 必须带子目录，见附录 B 第 3 条
            - name: TZ
              value: Asia/Shanghai
          resources:
            requests: {cpu: 200m, memory: 512Mi}
            limits:   {memory: 1Gi}
          readinessProbe:
            exec:
              command: ["pg_isready", "-U", "postgres", "-h", "127.0.0.1"]
            initialDelaySeconds: 10
            periodSeconds: 5
            timeoutSeconds: 3
          volumeMounts:
            - name: data
              mountPath: /var/lib/postgresql/data
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: ["ReadWriteOnce"]
        storageClassName: local-path
        resources:
          requests:
            storage: 10Gi
YAML
```

期望输出：无（命令成功就是没输出）。用 `wc -l /tmp/pg.yaml` 检查，应该是 84 行。

### Step 4 部署

```bash
kubectl apply -f /tmp/pg.yaml
```

期望输出四行：

```
service/pg-postgresql created
service/pg-headless created
statefulset.apps/pg-postgresql created
```

### Step 5 等它就绪

```bash
kubectl -n postgresql wait --for=condition=Ready pod/pg-postgresql-0 --timeout=120s
kubectl -n postgresql get pod,pvc
```

期望输出：

```
pod/pg-postgresql-0 condition met
NAME               READY   STATUS    RESTARTS   AGE
pod/pg-postgresql-0   1/1   Running   0          52s

NAME                                       STATUS   VOLUME   CAPACITY   ACCESS MODES   STORAGECLASS
persistentvolumeclaim/data-pg-postgresql-0   Bound    pvc-...  10Gi       RWO            local-path
```

`Running` + `Bound` 两个词同时出现才算成。只有 Pod 起来但 PVC 是 `Pending`，说明 StorageClass 没生效。

### Step 6 进去看看版本

```bash
kubectl -n postgresql exec pg-postgresql-0 -- psql -U postgres -tAc "select version();"
```

期望输出（`15.6` 是关键）：

```
PostgreSQL 15.6 (Debian 15.6-1.pgdg120+2) on x86_64-pc-linux-gnu, ...
```

容器内通过 unix socket 连接，默认 `trust` 认证，所以不用输密码。

### Step 7 建业务库和账号

```bash
kubectl -n postgresql exec -i pg-postgresql-0 -- psql -U postgres <<'SQL'
CREATE USER iceberg  WITH PASSWORD 'ice@2026';
CREATE USER platform WITH PASSWORD 'plat@2026';
CREATE USER dolphin  WITH PASSWORD 'ihk@7262' CREATEDB;
CREATE DATABASE iceberg_catalog OWNER iceberg;
CREATE DATABASE platform        OWNER platform;
CREATE DATABASE dolphinscheduler OWNER dolphin;
SQL
```

期望输出 6 行，三个 `CREATE ROLE`、三个 `CREATE DATABASE`。

三个账号各对应后面一篇教程，密码要和那边写的一致，否则连不上：

| 账号 | 密码 | 给谁用 |
|---|---|---|
| `postgres` | `wo307044` | 超管，只在本机 exec 时用 |
| `iceberg` | `ice@2026` | 教程 04 Iceberg REST Catalog |
| `platform` | `plat@2026` | 教程 05 SeaTunnel 示例表 |
| `dolphin` | `ihk@7262` | 教程 11 DolphinScheduler |

【本环境】**不要用 `psql -c "A; B; C"` 或一次给多个 `-c`**，那样整段会被包进一个事务，第二条 `CREATE DATABASE` 就会报 `CREATE DATABASE cannot run inside a transaction block`，而且前面的语句全部回滚。用上面的 heredoc 写法，每条自动提交。

### Step 8 从别的 Pod 远程连一次

这一步证实的正是后面 04/05/11 要用的连接方式：**跨命名空间必须写全称**。

```bash
kubectl -n postgresql run pg-client --restart=Never \
  --image=harbor:443/hub/library/postgres:15.6 --command -- /bin/sh -c \
  "PGPASSWORD=ice@2026 psql -h pg-postgresql.postgresql.svc.cluster.local \
     -U iceberg -d iceberg_catalog -c 'select 1 as ok;'"
kubectl -n postgresql wait --for=jsonpath='{.status.phase}'=Succeeded pod/pg-client --timeout=90s
kubectl -n postgresql logs pg-client
kubectl -n postgresql delete pod pg-client
```

期望输出：

```
 ok
----
  1
(1 row)
```

看到 `1` 说明：DNS 解析通 → 网络策略通 → 账号密码对 → 库存在。

---

## 四、验收清单

```bash
kubectl -n postgresql get sts,pod,pvc,svc
kubectl -n postgresql exec pg-postgresql-0 -- psql -U postgres -tAc "\l" | grep -E "iceberg_catalog|platform|dolphinscheduler"
```

逐项打勾：

- [ ] `sts/pg-postgresql` 是 `1/1`
- [ ] `pvc/data-pg-postgresql-0` 是 `Bound`，10Gi
- [ ] `svc/pg-postgresql` 有 ClusterIP，端口 5432
- [ ] `svc/pg-headless` 的 ClusterIP 是 `None`
- [ ] 三个库 `iceberg_catalog` / `platform` / `dolphinscheduler` 都在
- [ ] Step 8 的远程连接返回 `1`

---

## 五、用完要清理（可选）

```bash
kubectl delete -f /tmp/pg.yaml
kubectl -n postgresql delete pvc data-pg-postgresql-0
kubectl delete ns postgresql
```

注意顺序：**先删 StatefulSet 再删 PVC**。StatefulSet 的 `volumeClaimTemplates` 在删除时**不会**自动删 PVC，这是设计如此（防止误删数据），得手动删。

---

## 附录 A：为什么不用 bitnami 的 Helm Chart

网上 90% 的教程都是这两行：

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install pg bitnami/postgresql -n postgresql
```

本篇故意不用，有两个现实原因：

1. **bitnami 2025 年收紧了镜像仓库**：老的 `bitnami/postgresql:15.x`、`16.x` 标签全部从 Docker Hub 下架，只剩 `latest`（=17.2）。Chart 默认 tag 是空的，回落到 `appVersion`，而这个 tag 已经不存在 → `ImagePullBackOff`。
2. **`latest` 是学习环境的定时炸弹**：tag 为 `latest` 时 `imagePullPolicy` 默认变 `Always`，每次重建都要回源 Harbor；万一 Harbor 抖一下，Pod 就起不来。

所以这里只保留一个**确定性的**镜像 `postgres:15.6`（Harbor 里实测存在，151 MB），用手写 StatefulSet 部署，参数全在明面上。附录 E 里给了想用 Chart 时的正确写法。

---

## 附录 B：常见坑

1. **改 `POSTGRES_PASSWORD` 不会改已有库的密码**
   `POSTGRES_PASSWORD` 只在**首次初始化空数据目录**时生效。库已经建好后再改 Secret，Pod 重启也不会变。要改密码得进库执行 `ALTER USER postgres PASSWORD '...'`。

2. **误删 Pod ≠ 丢数据**
   数据在 PVC 里，`kubectl delete pod` 之后 StatefulSet 会重建同名 Pod 并挂回同一个 PVC。真正丢数据是删了 PVC。

3. **`PGDATA` 必须带子目录**
   `local-path` 提供的挂载点里可能有 `lost+found` 之类的东西，`initdb` 会拒绝在非空目录初始化，报 `directory "/var/lib/postgresql/data" exists but is not empty`。所以写 `/var/lib/postgresql/data/pgdata`。

4. **`CREATE DATABASE` 不能在事务块里**
   `psql -c "stmt1; stmt2"` 会当成一个事务。建库必须一条一条来（Step 7 的 heredoc 写法天然满足）。

5. **跨命名空间短写会解析失败**
   在 `iceberg` 命名空间里连 `pg-postgresql:5432` 会报 `could not translate host name`。必须 `pg-postgresql.postgresql.svc.cluster.local:5432`。

6. **`-n postgresql` 漏了会跑到 default**
   `kubectl exec` 不带 `-n` 时找的是 `default` 命名空间，会报 `pod not found`，看着像 Pod 挂了，其实只是找错地方。

---

## 附录 C：本次实操记录（2026-11-18）

| 项目 | 实测值 |
|---|---|
| 命名空间 | `postgresql` |
| 工作负载 | `statefulset/pg-postgresql`，1 副本 |
| 镜像 | `harbor:443/hub/library/postgres:15.6`（151 MB） |
| 版本 | PostgreSQL 15.6 (Debian 15.6-1.pgdg120+2) |
| 数据盘 | `pvc/data-pg-postgresql-0`，10Gi，`local-path` |
| 调度节点 | `xianchaonode2` |
| Service | `pg-postgresql` ClusterIP:5432；`pg-headless` ClusterIP=None |
| 内存占用 | requests 512Mi / limits 1Gi |
| 远程验证 | 从同命名空间临时 Pod 用全称连接，建表 + 查询成功 |

---

## 附录 D：官方文档与排障入口

- PostgreSQL 15 官方文档：https://www.postgresql.org/docs/15/
- `CREATE DATABASE` / `CREATE ROLE` 语法：https://www.postgresql.org/docs/15/sql-createdatabase.html
- Docker 官方镜像说明（环境变量、初始化脚本）：https://hub.docker.com/_/postgres
- 排障三连：

```bash
kubectl -n postgresql describe pod pg-postgresql-0      # 看 Events
kubectl -n postgresql logs pg-postgresql-0 --tail=50    # 看初始化日志
kubectl -n postgresql get pvc,pv                         # 看存储是否真的绑上
```

---

## 附录 E：进阶可选（本次未实施）

想用 Helm Chart 而不是手写 StatefulSet 时，正确写法是把镜像显式钉到 Harbor 里存在的 tag：

```bash
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install pg bitnami/postgresql -n postgresql \
  --set image.registry=harbor:443 \
  --set image.repository=hub/bitnami/postgresql \
  --set image.tag=latest \
  --set image.pullPolicy=IfNotPresent \
  --set auth.postgresPassword='wo307044' \
  --set primary.persistence.size=10Gi
```

前提是 Harbor 里有 `hub/bitnami/postgresql:latest`（目前是 17.2）。两条注意：

- `image.tag` 必须**显式给**，不给就会回落到 chart 的 `appVersion`，那个 tag 已经下架。
- 用 17.x 时，教程 04 的 Iceberg REST Catalog 建议同步升级到 1.6.0 以上，旧版本对 PG 17 的 JDBC 驱动兼容性没验证过。

生产形态还包括主从流复制、WAL 归档备份、`pgbouncer` 连接池，都属于另一个话题，学习阶段不引入。

## 附录 F：从本地电脑连接 PG（2026-11-19 已实施）

集群内的 `pg-postgresql` Service 原本是 ClusterIP，只能在集群里访问。要把 DBeaver、Navicat、pgAdmin 等本地客户端直连进来，用 **NodePort** 把 5432 映射到节点的 `30432` 端口：

```bash
kubectl -n postgresql patch svc pg-postgresql \
  -p '{"spec":{"type":"NodePort","ports":[{"name":"pg","port":5432,"targetPort":5432,"nodePort":30432}]}}'
```

NodePort 会在**三个节点上同时监听**，连哪个 IP 都通（已实测本机 → `192.168.40.181:30432` 连通）。

**本地客户端连接参数**：

| 参数 | 值 |
|---|---|
| Host | `192.168.40.180` / `181` / `182` 任一 |
| Port | `30432` |
| Database | `postgres`（或 `iceberg_catalog` / `platform` / `dolphinscheduler`） |
| User / Password | 见 Step 4 的账号表，超管 `postgres` |

**客户端推荐**（任选其一）：

- **DBeaver**（免费开源，推荐）：Community 版就够，支持 PG + MySQL + 一堆数据源，学习期一个工具看遍全栈；
- **pgAdmin**：PostgreSQL 官方工具，纯 PG 场景够用；
- **Navicat / DataGrip**：商业工具，顺手就用；
- **命令行**：本地装 `psql` 后 `psql -h 192.168.40.181 -p 30432 -U postgres -d postgres`。

**三点注意**：

1. 正文 Step 3 的 YAML 里 Service 仍是 ClusterIP——那是**集群内互调用的正确形态**，本附录是叠加的手工操作，两者不冲突；
2. 如果以后重跑教程 02 用正文 YAML 重新 apply，Service 会被改回 ClusterIP，需要再执行一次上面的 patch；
3. NodePort 等于把数据库直接暴露给整个局域网（且是超管账号）。学习环境可以接受；生产环境要换成 L4 Ingress / 端口白名单 / 独立的只读账号。
