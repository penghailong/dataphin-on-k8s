# 教程10：Doris 实时分析引擎

> 前置条件：教程 01（MinIO）、02（PostgreSQL）、04/05（Iceberg REST + 入湖）、07/08/09（Spark 写湖表、Trino 查询、Kyuubi SQL 服务化）已完成；本教程是数据栈「消费层」的最后一块拼图。
> 本教程链路：**MySQL 客户端 → Doris FE(9030) → Doris BE → local-path(PVC)**，用 **doris-operator 24.2.0** 在 K8S 上编排 1 FE + 1 BE 学习版。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。所有镜像走内网 Harbor，**未直连外网registry**。

## 一、学习目标

1. 理解 Doris 的定位：实时 OLAP 数据库（Upsert + 聚合模型），与 Trino/Kyuubi 的「查湖」分工；
2. 搞清 operator 路线的三个必备件：**CRD + operator Deployment + DorisCluster CR**，缺一不可；
3. 用 ghproxy.net 绕过 GitHub raw 封锁下载 operator/CRD yaml，处理 operator 与 init 镜像入库；
4. 用资源调优后的 CR 部署 1 FE + 1 BE（FE 1Gi/2Gi、BE 3Gi/6Gi，远小于原稿 4Gi/8Gi + 8Gi/16Gi）；
5. 建库建表，用**正确的 `AGGREGATE KEY`** 验证同 key 两行自动 SUM 合并（59+41=100）；
6. `SHOW BACKENDS` 验证 BE alive、`SHOW FRONTENDS` 验证 FE master 选举；
7. 开 NodePort 30930 从本机用 MySQL 协议直连；
8. 掌握本环境 9 个高频坑（CRD annotation 超限、GitHub raw 被墙、initImage、electionNumber、PV name、operator reconcile 卡死、FE 60s 探测、AGGREGATE vs UNIQUE、NodePort patch）。

## 二、Doris 是什么：一句话定位

Doris 是 **实时分析型数据库（OLAP）**：用 MySQL 协议接 SQL，秒级返回亿级数据的聚合结果，支持 Upsert 与预聚合，是报表看板、用户画像、指标大盘的查询层。

三个关键定位，用后端类比翻译：

- **FE + BE 分离架构**：FE（FrontEnd）管 SQL 解析、元数据、调度；BE（BackEnd）真正存数据、算数据。类比：FE 是「控制面/协调器（类似 Spark Driver + MySQL Server）」，BE 是「数据面/执行器（类似 Spark Executor + 存储节点）」；
- **预聚合模型**：建表时指定 key 与聚合方式（`SUM`/`MAX`/`MIN`），同 key 的数据在导入时自动合并——这是 Doris 快的核心。类比：数据库层面的「物化聚合视图」，写入时即合并，查询不需要现算；
- **MySQL 协议兼容**：9030 端口说 MySQL 协议，任意 MySQL 客户端/BI（DBeaver、Superset）直接连。类比：一个「长得像 MySQL 的分析引擎」，零改造接入现有工具链。

**与 Trino / Kyuubi 的分工**（同一数据栈，三种消费方式）：

| | Trino（教程 08） | Kyuubi（教程 09） | Doris（本篇） |
|---|---|---|---|
| 架构 | MPP 常驻集群 | server + 按需 Spark 引擎 | FE + BE 分离，各自 StatefulSet |
| 数据在哪 | S3 湖表 / PG，不存数据 | S3 湖表，不存数据 | **自己存**（BE 本地盘） |
| 数据可变性 | 读为主 | 读为主 | **支持 Upsert / 实时导入** |
| 交互协议 | Trino HTTP/JDBC | `jdbc:hive2://` | **MySQL 协议（9030）** |
| 适合 | 即席查湖、联邦查询 | JDBC 生态跑 Spark SQL | **高频报表、可变维度、BI 直连** |

在大栈中的位置：Spark/SeaTunnel 负责「写」，Trino/Kyuubi 负责「查湖」，**Doris 负责「把需要高频查、需要改的数据落地成可秒级聚合的表」**——它补上了「湖上数据查得慢、改不了」的短板。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| FE | FrontEnd：SQL 解析、元数据、Master 选举、调度 | 控制面 / Driver / MySQL Server |
| BE | BackEnd：存数据、执行聚合、心跳上报 | 数据面 / Executor + 本地存储 |
| DorisCluster CR | operator 的核心输入，描述 FE/BE 副本数、镜像、资源、PVC | 声明式「集群规格」配置 |
| AGGREGATE KEY | 聚合模型：同 key 的行按列定义的聚合函数合并 | 写入时物化的 GROUP BY |
| UNIQUE KEY | 唯一模型：同 key 保留最新一行（**不支持列聚合**） | KV 覆盖写 / Upsert |
| electionNumber | FE _master_ 选举参与者数量，学习版必须设 1 | 选举 quorum 大小 |
| `SHOW BACKENDS` | 查看 BE 存活、磁盘、tablet 数 | 查看数据节点健康检查 |
| MySQL 协议 9030 | FE 的查询端口，兼容 MySQL 客户端 | 服务的标准 SQL 入口 |

> **本篇的形态**：operator 24.2.0 + CRD `doris.selectdb.com/v1` + 1 FE + 1 BE + local-path PVC。不配多副本 FE（electionNumber=1），不配 cn/broker（教程用不到）。

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | 3 节点 amd64，containerd 1.6.33 |
| doris-operator | **24.2.0** | 镜像 `harbor:443/hub/selectdb/doris-operator:24.2.0`（源自 `selectdb/doris.k8s-operator:latest`，2024-11-22 build，controller-runtime v0.14.7；比 master 的 26.x 对 K8S 1.25 更稳） |
| DorisCluster CRD | `dorisclusters.doris.selectdb.com` | 从 release-24.2.0 的 `config/crd/bases/doris.selectdb.com_dorisclusters.yaml` 获取（8121 行） |
| Doris FE | **2.1.6** | 镜像 `harbor:443/hub/selectdb/doris.fe-ubuntu:2.1.6`，实际版本 `doris-2.1.6-rc04-653e315ba5` |
| Doris BE | **2.1.6** | 镜像 `harbor:443/hub/selectdb/doris.be-ubuntu:2.1.6`，同版本 |
| init 镜像 | `selectdb/alpine:latest` | operator 给 FE/BE 注入的 initContainer（跑 `sysctl`/`swapoff`），入库为 `harbor:443/hub/selectdb/alpine:latest` |
| MySQL 客户端 | **8.0** | `harbor:443/hub/library/mysql:8.0`（临时 Pod 用） |
| StorageClass | `local-path` | rancher.io/local-path，WaitForFirstConsumer |

> **为什么选 24.2.0 而不是 master**：master 分支的 operator 镜像 `apache/doris:operator-latest`（2026-08 build，26.x）用更新版 controller-runtime，K8S 1.25 兼容性未验证；24.2.0 是 2024 年版本，实测 reconcile 正常。两个版本的 yaml 都在 `working/doris/` 留档。

## 五、Step 0：前置检查

```bash
# 1. Harbor 里 FE/BE/MySQL 镜像在位（tag 用 API 确认）
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  /tmp/sshx/r.sh 'for r in "selectdb%252Fdoris.fe-ubuntu" "selectdb%252Fdoris.be-ubuntu" "library%252Fmysql"; do echo "== $r =="; curl -sk -u admin:Harbor12345 "https://127.0.0.1/api/v2.0/projects/hub/repositories/$r/artifacts?page_size=10" | grep -o "\"tags\":\[[^]]*\]"; done'
# 实测：fe-ubuntu / be-ubuntu → "name":"2.1.6"；mysql → "name":"8.0"

# 2. 集群现状：无 doris ns，worker 可用内存各约 9.5Gi（trino+kyuubi 已占约 3Gi）
kubectl get ns | grep doris || echo "doris ns 未创建（正常）"
kubectl get nodes -o custom-columns='N:.metadata.name,MEM:.status.allocatable.memory'
# xianchaonode1 / node2 各 9951828Ki / 9951836Ki

# 3. 加速通道确认（operator 与 alpine 镜像都要走这里）
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 ssh -o StrictHostKeyChecking=no root@192.168.40.180 \
  'for m in "docker.m.daocloud.io/selectdb/doris.k8s-operator:latest" "docker.m.daocloud.io/selectdb/alpine:latest"; do echo "== $m =="; timeout 25 docker manifest inspect $m >/dev/null 2>&1 && echo OK || echo FAIL; done'
# 实测两个都 OK
```

> **网络事实**：内网 DNS 污染 docker.io，任何 `docker pull selectdb/xxx` 都会卡在 `registry-1.docker.io`；所有镜像必须先经 `docker.m.daocloud.io` 或 `swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/` 加速拉取，再 tag/push 到 `harbor:443/hub/`。

## 六、Step 1：镜像入库（operator + init）

### 1.1 operator 镜像

24.2.0 的 operator yaml 默认用 `selectdb/doris.k8s-operator:latest`；实测该 tag 的镜像 build 于 2024-11-22，直接拉会被墙，走 swr 加速通道入库：

```bash
# 在 master 上执行
docker pull swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/selectdb/doris.k8s-operator:latest
docker tag swr.cn-north-4.myhuaweicloud.com/ddn-k8s/docker.io/selectdb/doris.k8s-operator:latest \
  harbor:443/hub/selectdb/doris-operator:24.2.0
docker push harbor:443/hub/selectdb/doris-operator:24.2.0
# 实测 digest: sha256:fee9793db50036535cbc9599ae2f0dfa52bc7e3d9a212adc47bf290738f17bb8
# 镜像大小 62.5MB，Created 2024-11-22
```

### 1.2 init 镜像（FE/BE initContainer 必需）

operator 会给 FE/BE 注入 initContainer 跑 `sysctl -w vm.max_map_count=2000000 && swapoff -a`，默认镜像 `selectdb/alpine:latest`——同样被墙。入库并在 CR 里显式指定：

```bash
docker pull docker.m.daocloud.io/selectdb/alpine:latest
docker tag docker.m.daocloud.io/selectdb/alpine:latest harbor:443/hub/selectdb/alpine:latest
docker push harbor:443/hub/selectdb/alpine:latest
# 实测 digest: sha256:6457d53fb065d6f250e1504b9bc42d5b6c65941d57532c072d929dd0628977d0
```

## 七、Step 2：下载 operator 与 CRD yaml（绕 GitHub raw 封锁）

GitHub raw / release 在本环境被墙，用本机（Windows）的 ghproxy.net 通道下载后上传到 master。

### 2.1 关键发现：文件名不是 `doris-operator.yaml`

原稿写 `config/operator/doris-operator.yaml`——**该文件不存在**。api.github.com 查目录确认，正确文件名是 **`config/operator/operator.yaml`**（master 与 release-24.2.0 均如此）。

```bash
# 本机（Windows Git Bash）执行
curl -sL -o working/doris/operator-24.2.0.yaml \
  "https://ghproxy.net/https://raw.githubusercontent.com/apache/doris-operator/release-24.2.0/config/operator/operator.yaml"
curl -sL -o working/doris/crd-doriscluster.yaml \
  "https://ghproxy.net/https://raw.githubusercontent.com/apache/doris-operator/release-24.2.0/config/crd/bases/doris.selectdb.com_dorisclusters.yaml"
# 实测：operator yaml 573 行，CRD yaml 8121 行
```

> 另一个坑：`https://ghproxy.net/https://github.com/apache/doris-operator/raw/master/...` 会返回 GitHub 的 HTML 页面（404 内容），必须用 `raw.githubusercontent.com` 路径。

### 2.2 改 operator yaml 的两处

下载下来的 `operator-24.2.0.yaml` 有两处必须改（改后存为 `operator-deploy.yaml`）：

```yaml
# 1. 镜像改为 Harbor（原 image: selectdb/doris.k8s-operator:latest）
image: harbor:443/hub/selectdb/doris-operator:24.2.0
imagePullPolicy: IfNotPresent

# 2. 资源下调（原 limits 4Gi / requests 2Gi，master 只有 3.7Gi allocatable，operator 会被挤爆）
resources:
  limits:   { cpu: "1", memory: 512Mi }
  requests: { cpu: 100m, memory: 128Mi }
# 实测 operator 稳态仅用 21Mi，512Mi limit 绰绰有余
```

> `ENABLE_WEBHOOK=false` 已是 yaml 默认值，webhook 配置保留但 `failurePolicy: Ignore`，不影响 CR 创建，无需删除。

### 2.3 上传到 master

```bash
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no root@192.168.40.180 \
  "cat > /root/doris-crd.yaml" < "working/doris/crd-doriscluster.yaml"

SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no root@192.168.40.180 \
  "cat > /root/doris-operator.yaml" < "working/doris/operator-deploy.yaml"
```

## 八、Step 3：安装 CRD + operator

### 3.1 创建 CRD（必须用 `kubectl create`，不能用 `apply`）

```bash
kubectl create -f /root/doris-crd.yaml
# customresourcedefinition.apiextensions.k8s.io/dorisclusters.doris.selectdb.com created
```

> **坑**：`kubectl apply -f` 会报 `metadata.annotations: Too long: must have at most 262144 bytes`。因为 CRD 有 8121 行，apply 追加的 `kubectl.kubernetes.io/last-applied-configuration` annotation 超过 256KB 上限。**首次创建用 `kubectl create`**；后续更新用 `kubectl replace` 或直接 `kubectl patch doriscluster`。

### 3.2 部署 operator

```bash
kubectl apply -f /root/doris-operator.yaml
# namespace/doris created
# role/... clusterrole/... serviceaccount/... webhook/... secret/... service/... deployment.apps/doris-operator created

kubectl -n doris get pods
# doris-operator-756d4756d5-9jhl5   1/1   Running   0   20s
```

确认 operator 日志无致命错误：

```bash
kubectl -n doris logs deploy/doris-operator --tail=20
# 期望：successfully acquired lease / Starting Controller doriscluster / Starting workers
# 启动瞬间可能报 "no matches for kind DorisCluster in version doris.selectdb.com/v1"——
# 那是 operator 比 CRD 早 2 秒启动造成的瞬时错误，controller-runtime 会自动重试恢复，不影响。
```

## 九、Step 4：部署 DorisCluster（资源调优版）

### 4.1 完整 CR

保存为 `/root/doris-cluster.yaml`（本地留档 `working/doris/doris-cluster.yaml`）：

```yaml
apiVersion: doris.selectdb.com/v1
kind: DorisCluster
metadata:
  name: doris
  namespace: doris
spec:
  feSpec:
    replicas: 1
    electionNumber: 1                       # 关键！默认 3，会把 FE 副本数强制改成 3
    image: harbor:443/hub/selectdb/doris.fe-ubuntu:2.1.6
    requests: { cpu: 500m, memory: 1Gi }
    limits:   { cpu: "2", memory: 2Gi }
    systemInitialization:
      initImage: harbor:443/hub/selectdb/alpine:latest   # 关键！默认 selectdb/alpine:latest 被墙
    persistentVolumes:
      - name: doris-meta                      # 关键！不写 name 会生成非法 PVC "-doris-fe-0"
        mountPath: /opt/apache-doris/fe/doris-meta
        persistentVolumeClaimSpec:
          accessModes: ["ReadWriteOnce"]
          resources: { requests: { storage: 20Gi } }
  beSpec:
    replicas: 1
    image: harbor:443/hub/selectdb/doris.be-ubuntu:2.1.6
    requests: { cpu: "2", memory: 3Gi }
    limits:   { cpu: "4", memory: 6Gi }
    systemInitialization:
      initImage: harbor:443/hub/selectdb/alpine:latest
    persistentVolumes:
      - name: doris-storage
        mountPath: /opt/apache-doris/be/storage
        persistentVolumeClaimSpec:
          accessModes: ["ReadWriteOnce"]
          resources: { requests: { storage: 50Gi } }
```

### 4.2 逐段解释（为什么这么写）

| 字段 | 值 | 原因（实测） |
|---|---|---|
| `feSpec.electionNumber` | `1` | 默认 3；replicas=1 时 operator 报 `FESpecSetError`，把副本强改成 3，3 个 FE 各 1Gi 请求会挤爆 worker。设 1 后单 FE 正常选举为 master |
| `feSpec.requests/limits` | 1Gi / 2Gi | 原稿 4Gi/8Gi 偏大；实测 FE 稳态仅 598Mi，1Gi 请求 + 2Gi limit 足够 |
| `beSpec.requests/limits` | 3Gi / 6Gi | 原稿 8Gi/16Gi 会挤爆 worker；实测 BE 稳态仅 875Mi，3Gi/6Gi 是「留足余量又不超分」的折中 |
| `systemInitialization.initImage` | Harbor alpine | operator 默认 `selectdb/alpine:latest` 被墙，BE initContainer 报 `ErrImagePull`（坑 4） |
| `persistentVolumes[].name` | `doris-meta` / `doris-storage` | 不填 name 时 operator 生成 PVC 名 `-doris-fe-0`（前导横线非法），StatefulSet 永久 `FailedCreate`（坑 5） |
| `replication_num=1`（建表时） | 单 BE | 单 BE 学习版必须设 1；生产 3 BE 用默认 3 副本 |

### 4.3 应用与等待

```bash
kubectl apply -f /root/doris-cluster.yaml
# doriscluster.doris.selectdb.com/doris created

kubectl -n doris get dorisclusters -w
# NAME    FESTATUS    BESTATUS
# doris   available   available    ← 最终状态（约 2 分钟后）

kubectl -n doris get pods -o wide
# doris-be-0                        1/1   Running   0   86s   10.244.102.110   xianchaonode2
# doris-fe-0                        1/1   Running   0   99s   10.244.102.109   xianchaonode2
# doris-operator-756d4756d5-9jhl5   1/1   Running   0   9m5s  10.244.102.100   xianchaonode2
```

**首次启动要等 2~3 分钟**，分两段：

1. FE 镜像拉取约 40 秒（首次）；
2. FE entrypoint 首次无 meta 时会探测 master **60 秒超时**才自启为 master（`probe_master_for_pod` 里 `PROBE_MASTER_POD0_TIMEOUT=60`）。日志刷 `master is not elected ... wait 2 s to next probe` 属正常，不是卡死；
3. BE 启动后自动向 FE 注册，`SHOW BACKENDS` 的 `Alive` 变 `true` 才算就绪。

```bash
# 观察 FE 启动日志（前 60s 是探测，之后才真正拉起 Java 进程）
kubectl -n doris logs doris-fe-0 --all-containers | tail -20
# 期望看到：RuntimeLogger ... FE started / thrift server started

# 观察 PVC 绑定
kubectl -n doris get pvc
# doris-meta-doris-fe-0      Bound   ...   20Gi   RWO   local-path
# doris-storage-doris-be-0   Bound   ...   50Gi   RWO   local-path
```

### 4.4 资源实测（学习版调优效果）

```bash
kubectl top pods -n doris --no-headers
# doris-be-0        251m   875Mi
# doris-fe-0         82m   598Mi
# doris-operator     4m     21Mi
```

三个 Doris Pod 全在 node2；node2 已分配 `memory requests 5396Mi (55%) / limits 10516Mi (108%)`——limits 超分是学习版多组件 co-locate 的结果，实际用量远低于 limits，无 OOM。生产环境应把 FE/BE 分散到不同节点。

## 十、Step 5：建库建表与聚合验证（重点）

### 5.1 连接 FE 的两种方式

**方式 A：临时 mysql-cli Pod（推荐，与集群内 Service 直连）**

```bash
kubectl -n doris run mysql-cli --rm -i --image=harbor:443/hub/library/mysql:8.0 \
  --restart=Never -- \
  mysql -h doris-fe-service.doris.svc.cluster.local -P 9030 -uroot -e 'SHOW FRONTENDS\G'
```

实测输出（FE master 选举成功）：

```
*************************** 1. row ***************************
              Name: fe_5b6b6963_2f4e_42c3_8f46_5aed982f743f
              Host: doris-fe-0.doris-fe-internal.doris.svc.cluster.local
       EditLogPort: 9010
          HttpPort: 8030
         QueryPort: 9030
           RpcPort: 9020
              Role: FOLLOWER
          IsMaster: true
             Alive: true
           Version: doris-2.1.6-rc04-653e315ba5
  CurrentConnected: Yes
```

> Service 名以实际 CR 生成的为准：`doris-fe-service`（ClusterIP，8030/9020/9030/9010）；headless 服务 `doris-fe-internal` 供 FE 节点间互认。原稿写的 `doris-cluster-fe-service.doris.svc.cluster.local` **不存在**，会报 `Unknown MySQL server host`。

**方式 B：直接在 FE Pod 里用内置 mysql 客户端（验收最快）**

```bash
kubectl -n doris exec doris-fe-0 -- mysql -h 127.0.0.1 -P 9030 -uroot -e 'SELECT 1'
```

### 5.2 正确的建表语句（修正原稿语法错误）

原稿写 `UNIQUE KEY(dt, user_id)` + `amount BIGINT SUM`——**语法矛盾**：UNIQUE 模型保留最新一行，不支持列聚合。实测正确写法是把 key 模型换成 AGGREGATE：

```sql
CREATE DATABASE IF NOT EXISTS shop;
USE shop;
CREATE TABLE IF NOT EXISTS user_orders (
  dt DATE,
  user_id BIGINT,
  amount BIGINT SUM          -- 聚合模型：同 dt+user_id 自动累加
)
AGGREGATE KEY(dt, user_id)   -- 关键：不是 UNIQUE KEY
DISTRIBUTED BY HASH(user_id) BUCKETS 3
PROPERTIES ( "replication_num" = "1" );
```

### 5.3 插入并验证 59+41=100

```sql
INSERT INTO user_orders VALUES
  ('2026-11-12', 1001, 59),
  ('2026-11-12', 1001, 41),
  ('2026-11-11', 1002, 200);

SELECT dt, user_id, amount FROM user_orders WHERE user_id = 1001;
-- 实测输出：
-- dt           user_id  amount
-- 2026-11-12   1001     100      ← 59 + 41 自动合并为 100

SELECT dt, SUM(amount) AS gmv FROM user_orders GROUP BY dt ORDER BY dt;
-- 实测输出：
-- dt           gmv
-- 2026-11-11   200
-- 2026-11-12   100
```

用命令行一次执行（验收脚本）：

```bash
kubectl -n doris exec doris-fe-0 -- mysql -h 127.0.0.1 -P 9030 -uroot -e \
  "USE shop; INSERT INTO user_orders VALUES ('2026-11-12',1001,59),('2026-11-12',1001,41),('2026-11-11',1002,200);"
kubectl -n doris exec doris-fe-0 -- mysql -h 127.0.0.1 -P 9030 -uroot -e \
  'USE shop; SELECT dt, user_id, amount FROM user_orders WHERE user_id = 1001;'
# dt	user_id	amount
# 2026-11-12	1001	100
```

> **重复 INSERT 的幂等性**：再跑一次同样的 INSERT，amount 会变成 200（59+41 再加一次 59+41）——这正是 AGGREGATE 模型的语义（累加）。若要「同 key 覆盖」，应改用 UNIQUE KEY 模型且**不写** `SUM`。

## 十一、Step 6：SHOW BACKENDS 验证 BE 存活

```bash
kubectl -n doris exec doris-fe-0 -- mysql -h 127.0.0.1 -P 9030 -uroot -e 'SHOW BACKENDS\G'
```

实测输出（关键字段）：

```
*************************** 1. row ***************************
              BackendId: 11002
                   Host: doris-be-0.doris-be-internal.doris.svc.cluster.local
          HeartbeatPort: 9050
                 BePort: 9060
               HttpPort: 8040
               BrpcPort: 8060
                  Alive: true              ← 关键：BE 存活
             TabletNum: 22                 ← 已创建 tablet 数
        AvailCapacity: 10.988 GB
        TotalCapacity: 49.976 GB
              UsedPct: 78.01 %
                ErrMsg:
                Version: doris-2.1.6-rc04-653e315ba5
               NodeRole: mix
```

> `UsedPct 78%` 是因为 PVC 声明 50Gi 但实际节点盘约 50GB，Doris 按「容量/已用」算出百分比，学习环境不影响。`Alive: true` 且 `ErrMsg` 为空才算 BE 就绪。

## 十二、Step 7：开 NodePort 从本机直连（加分项）

FE Service 默认是 ClusterIP，本机工具连不上。两处一起改（**必须 type 和 nodePort 同时 patch，只改 nodePort 会报 Forbidden**）：

```bash
kubectl -n doris patch svc doris-fe-service --type=merge -p '{
  "spec": {
    "type": "NodePort",
    "ports": [
      {"name":"http-port","port":8030,"targetPort":8030,"nodePort":30830},
      {"name":"rpc-port","port":9020,"targetPort":9020,"nodePort":30920},
      {"name":"query-port","port":9030,"targetPort":9030,"nodePort":30930},
      {"name":"edit-log-port","port":9010,"targetPort":9010,"nodePort":30910}
    ]
  }
}'

kubectl -n doris get svc doris-fe-service
# doris-fe-service   NodePort   10.102.255.224   <none>   8030:30830/TCP,9020:30920/TCP,9030:30930/TCP,9010:30910/TCP
```

**本机验证**（Windows PowerShell，TCP 握手应拿到 MySQL greeting）：

```powershell
$c = New-Object System.Net.Sockets.TcpClient
$c.Connect('192.168.40.180', 30930)
$s = $c.GetStream(); $buf = New-Object byte[] 256
$n = $s.Read($buf, 0, $buf.Length)
[Text.Encoding]::ASCII.GetString($buf, 0, $n)
$c.Close()
# 实测：78 字节 greeting，含 "5.7.99 ... mysql_native_password"（Doris 兼容 MySQL 5.7 协议）
```

从集群内经 NodePort 回环验证查询：

```bash
kubectl -n doris run mysql-cli-np --rm -i --image=harbor:443/hub/library/mysql:8.0 \
  --restart=Never -- mysql -h 192.168.40.180 -P 30930 -uroot -e \
  'USE shop; SELECT dt, user_id, amount FROM user_orders WHERE user_id=1001;'
# 实测：2026-11-12   1001   100
```

本地接入参数：

| 客户端 | 连接参数 |
|---|---|
| MySQL CLI | `mysql -h 192.168.40.180 -P 30930 -u root`（无密码） |
| DBeaver | MySQL 驱动，Host `192.168.40.180`，Port `30930`，Database `shop`，用户名 `root`，密码空 |
| JDBC | `jdbc:mysql://192.168.40.180:30930/shop?useSSL=false`（MySQL 驱动即可，无需 Doris 专用驱动） |
| Web UI | 浏览器开 `http://192.168.40.180:30830`，看 FE 的 HTTP 管理界面 |

## 十三、Doris 架构与数据模型（选读）

一条 INSERT 进来后发生什么：

```
MySQL 客户端 (9030)
      │
      ▼
FE：解析 SQL → 元数据校验 → 生成执行计划 → 选 master FOLLOWER 协调
      │
      ▼
FE 把计划切片下发到 BE（按 HASH(user_id) 分桶，本例 3 桶）
      │
      ▼
BE：本地盘落数据 + 按 AGGREGATE KEY 合并同 key 的行（写入时聚合）
      │
      ▼
BE 心跳上报 tablet 数/磁盘用量 → FE 维护元数据 → SHOW BACKENDS 可见
```

**三种数据模型对比**（建表时选错会导致查询结果不符预期）：

| 模型 | 关键字 | 同 key 行为 | 适用场景 |
|---|---|---|---|
| 聚合模型 | `AGGREGATE KEY(...)` + `col SUM/MAX/MIN` | **累加/取最大** | 指标汇总、GMV、PV/UV（本篇） |
| 唯一模型 | `UNIQUE KEY(...)` | **覆盖**（保留最新） | 用户属性表、可变更维度 |
| 明细模型 | `DUPLICATE KEY(...)` | **都保留** | 原始日志、订单明细 |

> 原稿把 `UNIQUE KEY` 和 `SUM` 混用是典型错误：UNIQUE 模型下 `SUM` 不生效（或不合法），必须用 AGGREGATE KEY。这是本篇最关键的修正。

## 十四、验收清单

| # | 验收点 | 命令/期望（实测值） |
|---|---|---|
| 1 | 镜像 tag | Harbor `selectdb/doris.fe-ubuntu` / `doris.be-ubuntu` 有 `2.1.6`；`selectdb/doris-operator` 有 `24.2.0`；`selectdb/alpine` 有 `latest` |
| 2 | CRD 创建 | `kubectl get crd dorisclusters.doris.selectdb.com` → 存在 |
| 3 | operator Ready | `kubectl -n doris get pods` → `doris-operator-xxx 1/1 Running` |
| 4 | CR 状态 | `kubectl -n doris get dorisclusters` → `FESTATUS=available BESTATUS=available` |
| 5 | FE/BE Pod | `doris-fe-0` / `doris-be-0` → `1/1 Running` |
| 6 | FE master | `SHOW FRONTENDS\G` → `IsMaster: true`、`Alive: true` |
| 7 | BE 存活 | `SHOW BACKENDS\G` → `Alive: true`、`ErrMsg:` 空 |
| 8 | 建表 | `USE shop; SHOW TABLES` → `user_orders` |
| 9 | 聚合验证 | 同 key 两行 INSERT → `SELECT` 得 `2026-11-12 / 1001 / 100`（59+41） |
| 10 | 分组聚合 | `SELECT dt, SUM(amount) ... GROUP BY dt` → `2026-11-11/200`、`2026-11-12/100` |
| 11 | PVC 绑定 | `doris-meta-doris-fe-0` (20Gi) / `doris-storage-doris-be-0` (50Gi) → `Bound` |
| 12 | 本地接入 | NodePort 30930 TCP greeting；经 NodePort 查询得 `100` |

全过，这一节完成。

## 十五、小结

本教程打通了数据栈消费层的最后一块：**用 doris-operator 在 K8S 上声明式部署 1 FE + 1 BE，用 MySQL 协议建库建表，验证了 AGGREGATE 模型的写入时聚合（59+41=100）**。最关键的实测发现有三个：① operator 的 CR 必须显式设 `electionNumber=1` 和 `persistentVolumes[].name`，否则 FE 副本被强改成 3、PVC 名非法；② CRD 首次创建必须用 `kubectl create`（apply 会因 annotation 超限失败）；③ 原稿的 `UNIQUE KEY + SUM` 是错误写法，正确是 `AGGREGATE KEY`。

至此数据栈完整闭环：**PG（业务库）→ Spark/SeaTunnel（入湖）→ Trino/Kyuubi（查湖）→ Doris（高频可变数据的秒级聚合查询）**。四套查询出口各有分工，覆盖从即席分析到 BI 报表的全场景。

---

## 附录 A：本次实跑踩坑记录

1. **GitHub raw 被墙 + 文件名写错**
   原稿 `config/operator/doris-operator.yaml` 不存在，正确是 `config/operator/operator.yaml`。且 `ghproxy.net/https://github.com/.../raw/...` 返回 HTML 页，必须用 `ghproxy.net/https://raw.githubusercontent.com/...`。CRD 在 `config/crd/bases/doris.selectdb.com_dorisclusters.yaml`。

2. **CRD `kubectl apply` 报 annotation 超限**
   `metadata.annotations: Too long: must have at most 262144 bytes`——CRD 8121 行，apply 追加的 last-applied annotation 超 256KB。**首次创建用 `kubectl create -f`**。

3. **operator 镜像与 init 镜像都指向 docker.io**
   `selectdb/doris.k8s-operator:latest` 和 `selectdb/alpine:latest` 都被墙（Head 请求 registry-1.docker.io 超时）。分别经 swr / daocloud 加速拉取 → tag → push Harbor，再改 operator yaml 的 image、CR 的 `systemInitialization.initImage`。

4. **BE initContainer `ErrImagePull`**
   BE Pod 卡 `Init:ErrImagePull`，`kubectl describe` 显示拉 `selectdb/alpine:latest` 失败。CRD 里 `initImage` 的层级是 `spec.beSpec.systemInitialization.initImage`（不是 `beSpec.initImage`），设对后 STS initContainer 镜像变成 Harbor 地址即可。

5. **`persistentVolumes[].name` 不写 → PVC 名非法**
   不填 name 时 operator 生成 PVC `-doris-fe-0`（前导横线），StatefulSet 永久 `FailedCreate`：
   `PersistentVolumeClaim "-doris-fe-0" is invalid: metadata.name: Invalid value`。
   填 `name: doris-meta` / `name: doris-storage` 后 PVC 名变为 `doris-meta-doris-fe-0`，正常 Bound。

6. **`electionNumber` 默认 3 把 FE 副本强改成 3**
   CR 里 `replicas: 1` 但 operator 报 `The number of fe ElectionNumber(3) is large than Replicas(1)`，把 STS 副本数改成 3。设 `feSpec.electionNumber: 1` 修复（注意：patch 后若 STS 已被改坏，需删 CR 重建或 scale STS 触发重建）。

7. **operator reconcile 卡在 `connection refused`**
   FE 起不来时 operator 每轮 reconcile 都先尝试连 FE 9030 做 ScaleDownObserver，失败后就不往下创建 STS——形成「没 Pod 就没连接、没连接就不建 Pod」死锁。**解法：删 CR 重建**（`kubectl delete doriscluster doris` → `kubectl apply -f`），让 operator 从初始路径重新走一遍。

8. **FE 首次启动要等 60 秒 master 探测**
   entrypoint 首次无 meta 时跑 `probe_master_for_pod`，`show frontends` 连不上自己（FE 还没起），刷 `master is not elected ... wait 2 s` 约 30 次（60s）才超时自启为 master。日志看着像卡死，实际正常——**别急着删 Pod**。

9. **`UNIQUE KEY` + `SUM` 语法矛盾**
   原稿建表 `amount BIGINT SUM` + `UNIQUE KEY(dt,user_id)`。UNIQUE 模型不支持列聚合，正确是 `AGGREGATE KEY(dt,user_id)`。修正后实测 `59+41=100` 通过。

10. **NodePort patch 要 type + nodePort 一起**
    只 patch `nodePort` 会报 `may not be used when type is 'ClusterIP'`。必须 `-p '{"spec":{"type":"NodePort","ports":[...]}}'` 一次性改。

11. **Service 名与原稿不符**
    原稿写 `doris-cluster-fe-service.doris.svc.cluster.local`，实际 CR 生成的是 `doris-fe-service`。用 `kubectl -n doris get svc` 确认实际名字。

## 附录 B：最终 yaml / 文件全量参考

| 文件 | 用途 | 本地留档 |
|---|---|---|
| `crd-doriscluster.yaml` | DorisCluster CRD（8121 行），`kubectl create` 创建 | `working/doris/crd-doriscluster.yaml` |
| `operator-deploy.yaml` | operator Deployment（573 行，已改 Harbor 镜像 + 降资源） | `working/doris/operator-deploy.yaml` |
| `doris-cluster.yaml` | DorisCluster CR（FE/BE 资源调优 + name + initImage + electionNumber） | `working/doris/doris-cluster.yaml` |
| `doris-operator-master.yaml` | master 分支 operator yaml（26.x，未采用，留档对比） | `working/doris/doris-operator-master.yaml` |
| `operator-24.2.0.yaml` | release-24.2.0 原始 operator yaml（未改） | `working/doris/operator-24.2.0.yaml` |
| `crd-doriscluster-master.yaml` | master 分支 CRD（9512 行，未采用） | `working/doris/crd-doriscluster-master.yaml` |

统一变量速查：

| 项 | 值 |
|---|---|
| 命名空间 | `doris` |
| CR | `doris`（`doris.selectdb.com/v1` / `DorisCluster`） |
| operator 镜像 | `harbor:443/hub/selectdb/doris-operator:24.2.0` |
| FE / BE 镜像 | `harbor:443/hub/selectdb/doris.fe-ubuntu:2.1.6` / `harbor:443/hub/selectdb/doris.be-ubuntu:2.1.6` |
| init 镜像 | `harbor:443/hub/selectdb/alpine:latest` |
| MySQL 客户端 | `harbor:443/hub/library/mysql:8.0` |
| 集群内 FE 地址 | `doris-fe-service.doris.svc.cluster.local:9030` |
| 本地 FE 地址 | `192.168.40.180:30930`（NodePort） |
| FE Web UI | `http://192.168.40.180:30830` |
| 库 / 表 | `shop` / `shop.user_orders` |
| 资源 | FE requests 500m/1Gi limits 2/2Gi；BE requests 2/3Gi limits 4/6Gi；operator 100m/128Mi → 1/512Mi |
| PVC | `doris-meta-doris-fe-0` (20Gi) / `doris-storage-doris-be-0` (50Gi)，local-path |

## 附录 C：清场步骤（本篇部署默认保留）

```bash
# 1. 按清场约定：doris ns 保留（后续教程可能用），只删临时 Pod/验证数据
kubectl -n doris delete pod mysql-cli mysql-cli-np mysql-cli-np2 2>/dev/null || true

# 2. 如需删除验证表（保留库/集群）：
kubectl -n doris exec doris-fe-0 -- mysql -h 127.0.0.1 -P 9030 -uroot \
  -e 'DROP TABLE IF EXISTS shop.user_orders;'

# 3. 如需彻底删除 Doris（一般不要做）：
# kubectl -n doris delete doriscluster doris
# kubectl -n doris delete sts doris-fe doris-be
# kubectl -n doris delete pvc doris-meta-doris-fe-0 doris-storage-doris-be-0
# kubectl delete -f /root/doris-operator.yaml       # 会删 doris ns，谨慎
# kubectl delete crd dorisclusters.doris.selectdb.com

# 4. 保留项（不要删）：
#    Harbor 里的 4 个镜像（doris.fe/doris.be/doris-operator/alpine）
#    working/doris/ 下的 6 个 yaml 留档
#    NodePort 30930 映射（后续可从本机连 Doris）
```

> 注意：local-path PVC 的数据落在 node2 的宿主机目录（`/var/lib/rancher/local-path-provisioner/`），删 PVC 会删数据；学习版 `shop.user_orders` 只有 3 行，删不删无所谓。

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| `kubectl apply -f crd` 报 `Too long: 262144 bytes` | CRD 太大，apply 的 last-applied annotation 超限 | 首次用 `kubectl create -f` |
| `no matches for kind DorisCluster` | operator 比 CRD 早启动的瞬时错误 | 等 10s，controller-runtime 自动重试恢复 |
| operator 日志刷 `connection refused` 且不建 STS | FE 起不来导致 reconcile 死锁 | 删 CR 重建：`kubectl delete doriscluster doris -n doris` → apply |
| FE STS 副本数变 3 | `electionNumber` 默认 3 | CR 设 `feSpec.electionNumber: 1`，必要时删 CR 重建 |
| PVC `-doris-fe-0` invalid | `persistentVolumes` 没写 `name` | 补 `name: doris-meta` / `doris-storage` |
| BE `Init:ErrImagePull` 拉 `selectdb/alpine:latest` | init 镜像被墙 | 入库 Harbor，CR 设 `systemInitialization.initImage` |
| FE 日志刷 `master is not elected` 超 1 分钟 | 首次无 meta 的 60s master 探测 | 正常，等满 60s 自动自启；别删 Pod |
| `SHOW BACKENDS` 的 `Alive: false` | BE 还没注册 FE 或心跳断 | 等 1~3 分钟；`kubectl logs doris-be-0` 看注册日志 |
| 建表报 `Unknown MySQL server host 'doris-cluster-fe-service'` | Service 名写错 | 用 `doris-fe-service.doris.svc.cluster.local`（`kubectl get svc` 确认） |
| 建表报 `SUM is not supported for UNIQUE table` | 模型用错 | 改 `AGGREGATE KEY(dt, user_id)` |
| 同 key 查询只看到 1 行但值不对 | AGGREGATE 模型已累加，重跑 INSERT 会再累加 | 用 `SELECT` 确认值；要覆盖改用 UNIQUE 模型（不写 SUM） |
| 本机连不上 30930 | svc 还是 ClusterIP | 按 Step 7 同时 patch type + nodePort |
| Pod OOMKilled | limits 太小 | 学习版写死 FE 2Gi / BE 6Gi（实测稳态 598Mi/875Mi） |
