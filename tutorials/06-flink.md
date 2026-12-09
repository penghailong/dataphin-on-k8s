# 教程06：Flink 流计算与 Checkpoint

> 本篇所有命令均在当前集群（K8S 1.25，3 节点）实测通过，状态与输出取自真实执行结果。

## 怎么读这篇

| 内容类型 | 在哪 | 该怎么用 |
|---|---|---|
| **操作步骤**（Step 1~7） | 正文 | 逐条复制执行，对照「期望输出」 |
| **原理说明** | 附录 A | 跑通后再看，不影响操作 |
| **踩坑记录** | 附录 C | 报错时先来这里查 |

预计耗时 25 分钟，内存占用约 3.5 GiB（operator 1 GiB + JobManager 1 GiB + TaskManager 1.5 GiB）。

## 一、这篇要解决什么

Flink 是流计算引擎：数据一条条进来，作业一直跑着，秒级处理。它和前面几篇（MinIO / PG / Iceberg / SeaTunnel）的关系是——**SeaTunnel 干的是「定时批量搬数」，Flink 干的是「持续不断搬数」**。

本篇的目标不是把 Flink 用全，而是搞清楚三件事：

1. 在 K8S 上，一个 Flink 作业是怎么被「声明式」提交的（`FlinkDeployment` 这个 CR）；
2. Checkpoint 到底落在哪里、长什么样（本篇直接落到 MinIO，你能亲眼看到目录）；
3. 挂掉一个 TaskManager 之后，作业怎么自己活过来。

**Flink CDC 不在本篇正文**。原因写在附录 B：它需要给 PG 开 logical replication，属于「改前置组件」的操作，等主线走完再单独做一篇 06b 更稳。

## 二、三个必须先建立的概念

| 概念 | 一句话 | 在 K8S 上的表现 |
|---|---|---|
| JobManager / TaskManager | 前者管调度、后者干活 | 各是一个 Pod（TM 可多副本） |
| Checkpoint | 周期性把「算到哪了」存到外部存储 | 本篇存到 `s3://warehouse/flink/checkpoints` |
| FlinkDeployment | 一个 CR = 一个 Flink 集群 + 一个作业 | `kubectl get flinkdeployment` |

关键认知：**在 Operator 模式下，你不 `kubectl run` 任何 Flink 进程，只提交一个 CR**。JobManager、TaskManager、Service、ConfigMap 全部由 Operator 根据 CR 生成。

## 三、前置检查

### Step 0.1 确认镜像在 Harbor

```bash
curl -sk -u admin:Harbor12345 \
  "https://192.168.40.132/v2/hub/library/flink/tags/list"
```

期望输出：

```json
{"name":"hub/library/flink","tags":["1.18"]}
```

同名镜像还有 Operator：

```bash
curl -sk -u admin:Harbor12345 \
  "https://192.168.40.132/v2/ghcr/apache/flink-kubernetes-operator/tags/list"
```

```json
{"name":"ghcr/apache/flink-kubernetes-operator","tags":["1.9.0"]}
```

镜像内部是 **Flink 1.18.1**（`image:1.18` 的实际版本）。

### Step 0.2 确认 S3 插件已在三个节点

Flink 写 `s3://` 需要 `flink-s3-fs-hadoop` 插件。官方镜像把它放在 `/opt/flink/opt/`，**不在 classpath 上**，必须显式放到 `plugins/` 目录才生效。本集群已经把 jar 放到三个节点的 `/opt/flink-plugins/`：

```bash
for n in 180 181 182; do
  ssh root@192.168.40.$n "ls -lh /opt/flink-plugins/flink-s3-fs-hadoop-1.18.1.jar"
done
```

期望每个节点都有 `30M` 的这个文件。

**没有的话怎么补**（换节点、重装系统时用）：

```bash
# 1) 从镜像里把 jar 抠出来（任意一个能跑 flink 镜像的 Pod 都行）
kubectl -n default run flink-src --restart=Never \
  --image=harbor:443/hub/library/flink:1.18 --command -- sleep 300
kubectl -n default wait --for=jsonpath='{.status.phase}'=Running pod/flink-src --timeout=120s
kubectl -n default cp flink-src:/opt/flink/opt/flink-s3-fs-hadoop-1.18.1.jar \
  ./flink-s3-fs-hadoop-1.18.1.jar
kubectl -n default delete pod flink-src

# 2) 分发到三个节点
for n in 180 181 182; do
  ssh root@192.168.40.$n "mkdir -p /opt/flink-plugins"
  scp flink-s3-fs-hadoop-1.18.1.jar root@192.168.40.$n:/opt/flink-plugins/
done
```

### Step 0.3 建命名空间

```bash
kubectl create namespace flink
```

## 四、部署 Operator

### Step 1 安装 Operator

```bash
helm install flink-kubernetes-operator \
  https://archive.apache.org/dist/flink/flink-kubernetes-operator-1.9.0/flink-kubernetes-operator-1.9.0-helm.tgz \
  -n flink \
  --set image.repository=harbor:443/ghcr/apache/flink-kubernetes-operator \
  --set image.tag=1.9.0 \
  --set image.pullPolicy=IfNotPresent \
  --set webhook.create=false \
  --set watchNamespaces="{flink}"
```

期望输出（尾部）：

```
NAME: flink-kubernetes-operator
LAST DEPLOYED: ...
NAMESPACE: flink
STATUS: deployed
REVISION: 1
```

**为什么必须 `--set webhook.create=false`**：这个 Chart 的 webhook 证书默认交给 cert-manager 签发，本集群没装 cert-manager，不禁用会直接失败：

```
Error: INSTALLATION FAILED: unable to build kubernetes objects from release manifest:
[resource mapping not found for name: "flink-operator-serving-cert" ...
 no matches for kind "Certificate" in version "cert-manager.io/v1" ...]
```

关掉 webhook 的代价是**没有 CRD 字段校验和默认值注入**，学习环境完全够用；生产环境应该装 cert-manager 再打开。

### Step 2 验收 Operator

```bash
kubectl -n flink rollout status deploy/flink-kubernetes-operator --timeout=180s
kubectl -n flink get pods
kubectl get crd | grep -i flink
```

期望输出：

```
deployment "flink-kubernetes-operator" successfully rolled out
NAME                                         READY   STATUS    RESTARTS   AGE
flink-kubernetes-operator-74f4775c94-b2t2l   1/1     Running   0          21s

flinkdeployments.flink.apache.org    2026-11-24T04:56:00Z
flinksessionjobs.flink.apache.org    2026-11-24T04:56:00Z
```

两个 CRD 就是全部能力入口：`FlinkDeployment`（一整个 Flink 集群 + 作业）、`FlinkSessionJob`（往已有集群里塞作业，本篇不用）。

## 五、第一个作业：WordCount

### Step 3 提交 `wordcount` 的 FlinkDeployment

保存为 `wc.yaml`：

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: wordcount
  namespace: flink
spec:
  image: harbor:443/hub/library/flink:1.18
  imagePullPolicy: IfNotPresent
  flinkVersion: v1_18
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
  serviceAccount: flink
  jobManager:
    resource: { cpu: 0.5, memory: "1024m" }
  taskManager:
    resource: { cpu: 0.5, memory: "1536m" }
  job:
    jarURI: local:///opt/flink/examples/streaming/WordCount.jar
    entryClass: org.apache.flink.streaming.examples.wordcount.WordCount
    parallelism: 2
    upgradeMode: stateless
```

```bash
kubectl apply -f wc.yaml
```

期望输出：`flinkdeployment.flink.apache.org/wordcount created`

**四个字段必须解释清楚**：

| 字段 | 作用 | 填错的后果 |
|---|---|---|
| `jarURI: local:///...` | 作业 jar 在**镜像内部**的路径 | 写 `file://` 会去节点上找，找不到 |
| `entryClass` | 主类全名 | 不写则读 jar 的 MANIFEST，examples 里有清单，可以不写 |
| `serviceAccount: flink` | TM 动态创建 Pod 时用的身份 | 用 `default` 会因 RBAC 不足无法创建 TM Pod |
| `upgradeMode: stateless` | 重新部署时丢弃状态 | 学习环境用这个；生产改 `last-state` 从 checkpoint 恢复 |

### Step 4 观察作业

```bash
kubectl -n flink get flinkdeployment
kubectl -n flink get pods
```

期望输出（30~60 秒后）：

```
NAME        JOB STATUS   LIFECYCLE STATE
wordcount   FINISHED     STABLE

NAME                          READY   STATUS    RESTARTS   AGE
flink-kubernetes-operator-... 1/1     Running   0          2m
wordcount-569775fb44-l7lwp    1/1     Running   0          2m    # JobManager
wordcount-taskmanager-1-1     1/1     Running   0          1m    # TaskManager
```

**`FINISHED` 不是失败**。WordCount 是有界作业（读完固定文本就结束），所以 Job 状态是 `FINISHED`，但 Pod 还在（`LIFECYCLE STATE: STABLE` 表示 Flink 集群活着，只是没作业在跑）。判断「跑没跑成功」看的是有没有 `FAILED` 和异常重启。

看输出（WordCount 的结果打在 TaskManager 的 stdout）：

```bash
kubectl -n flink logs wordcount-taskmanager-1-1 | grep -E '> \(' | head -5
```

期望输出（词频是随机的，格式固定）：

```
2> (to,1)
2> (be,1)
```

`2>` / `1>` 是并行子任务编号（parallelism=2），后面是 `(单词,次数)`。

再用 REST 接口确认一次（这才是「机器可读」的验收方式）：

```bash
IP=$(kubectl -n flink get pod -l app=wordcount,component=jobmanager -o jsonpath='{.items[0].status.podIP}')
curl -s http://$IP:8081/jobs
```

期望输出：

```json
{"jobs":[{"id":"9685c943d42881f52048d2bf29df1279","status":"FINISHED"}]}
```

想看 UI 就 `kubectl -n flink port-forward svc/wordcount-rest 8081:8081`，浏览器打开 `http://localhost:8081`。Operator 会自动创建 `<名字>-rest` 这个 Service。

### Step 5 删掉 WordCount，腾出内存

```bash
kubectl -n flink delete flinkdeployment wordcount
```

下一步的流式作业是常驻的，两个作业同时开会白占约 2.5 GiB。

## 六、常驻流作业 + Checkpoint 落 MinIO

这是本篇的核心。前面 WordCount 只是证明「Operator 能提交作业」，现在要证明「状态能持久化到对象存储」。

### Step 6 提交 `streaming`（TopSpeedWindowing）

保存为 `streaming.yaml`：

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: streaming
  namespace: flink
spec:
  image: harbor:443/hub/library/flink:1.18
  imagePullPolicy: IfNotPresent
  flinkVersion: v1_18
  serviceAccount: flink
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "2"
    execution.checkpointing.interval: "10s"
    execution.checkpointing.mode: EXACTLY_ONCE
    state.checkpoints.dir: s3://warehouse/flink/checkpoints
    state.savepoints.dir: s3://warehouse/flink/savepoints
    s3.endpoint: http://minio.minio.svc.cluster.local:9000
    s3.path.style.access: "true"
    s3.access-key: admin
    s3.secret-key: minio12345
  podTemplate:
    spec:
      containers:
        - name: flink-main-container
          env:
            - { name: AWS_ACCESS_KEY_ID, value: admin }
            - { name: AWS_SECRET_ACCESS_KEY, value: minio12345 }
            - { name: AWS_REGION, value: us-east-1 }
          volumeMounts:
            - name: s3-plugin
              mountPath: /opt/flink/plugins/s3-fs-hadoop/flink-s3-fs-hadoop-1.18.1.jar
              subPath: flink-s3-fs-hadoop-1.18.1.jar
      volumes:
        - name: s3-plugin
          hostPath:
            path: /opt/flink-plugins
            type: Directory
  jobManager:
    resource: { cpu: 0.5, memory: "1024m" }
  taskManager:
    resource: { cpu: 0.5, memory: "1536m" }
  job:
    jarURI: local:///opt/flink/examples/streaming/TopSpeedWindowing.jar
    entryClass: org.apache.flink.streaming.examples.windowing.TopSpeedWindowing
    parallelism: 1
    upgradeMode: stateless
    state: running
```

```bash
kubectl apply -f streaming.yaml
```

三个配置段落各自解决一个问题，缺一个就报错：

| 段落 | 解决什么 | 缺了会怎样 |
|---|---|---|
| `state.checkpoints.dir` + `s3.*` | checkpoint 写到哪里、怎么连 MinIO | 报 `Could not find a file system implementation for scheme 's3'` |
| `podTemplate.volumes` + `volumeMounts` | 把 S3 插件塞进 `plugins/` | 同上（镜像默认不带插件） |
| `env: AWS_*` | S3 客户端拿凭据 | 报 `Access Denied` 或 `Unable to load region` |

`subPath` 只覆盖那一个 jar，不能整目录挂载——整目录挂会把 `plugins/` 里原有的 8 个 metrics 插件埋掉。

### Step 7 验收：作业 RUNNING + checkpoint 落到 MinIO

```bash
kubectl -n flink get flinkdeployment
kubectl -n flink get pods
```

期望输出：

```
NAME        JOB STATUS   LIFECYCLE STATE
streaming   CREATED      STABLE

streaming-7c686f9f44-mgcgd    1/1   Running   # JobManager
streaming-taskmanager-1-1     1/1   Running   # TaskManager
```

`JOB STATUS` 这一列在 Operator 里刷新有延迟，**以 REST 为准**：

```bash
IP=$(kubectl -n flink get pod -l app=streaming,component=jobmanager -o jsonpath='{.items[0].status.podIP}')
curl -s http://$IP:8081/jobs/overview
```

期望输出（关键片段）：

```json
{"jobs":[{"jid":"a79c0059389992b32ad2e9ee5f126101","name":"CarTopSpeedWindowingExample",
 "state":"RUNNING","tasks":{"running":2,"total":2,...}}]}
```

`state=RUNNING` 且 `tasks.running=2` 才算真跑起来。

现在看 checkpoint 落盘：

```bash
kubectl -n minio exec deploy/minio -- sh -c 'ls -R /data/warehouse/flink'
```

期望输出（`chk-N` 的 N 会持续增长）：

```
/data/warehouse/flink/checkpoints/a79c0059389992b32ad2e9ee5f126101:
chk-3
shared__XLDIR__
taskowned__XLDIR__
```

三个东西的含义：

| 名字 | 是什么 |
|---|---|
| `chk-3` | 第 3 次 checkpoint 的**元数据**（`_metadata` 文件） |
| `shared__XLDIR__` | 多算子共享的状态文件 |
| `taskowned__XLDIR__` | 各 TaskManager 自己产生的状态 |

路径结构是 `checkpoints/<job-id>/`，job-id 就是 REST 里那个 `jid`——**两边能对上，就说明「作业状态」和「对象存储里的文件」是同一份东西**。

### Step 8 故障自愈：手动杀 TaskManager

```bash
kubectl -n flink delete pod -l app=streaming,component=taskmanager
```

等 40 秒：

```bash
kubectl -n flink get pods
```

期望输出——注意 **TM 的名字从 `-1-1` 变成了 `-1-2`**：

```
streaming-taskmanager-1-2   1/1   Running   0   45s
```

JobManager 发现 worker 少了，会通过 `serviceAccount: flink` 的权限**自己创建一个新的 TM Pod**（这一步是 Flink 原生行为，不是 Operator 干的）。

再确认作业活着、checkpoint 继续长：

```bash
IP=$(kubectl -n flink get pod -l app=streaming,component=jobmanager -o jsonpath='{.items[0].status.podIP}')
curl -s http://$IP:8081/jobs/overview | grep -o '"state":"[A-Z]*"' | head -1
kubectl -n minio exec deploy/minio -- sh -c 'ls /data/warehouse/flink/checkpoints/*/ | tr "\n" " "'
```

期望输出：

```
"state":"RUNNING"
chk-8 shared__XLDIR__ taskowned__XLDIR__
```

**从 `chk-4` 长到 `chk-8`，这就是 checkpoint 生效的直接证据**：TM 被杀期间作业中断，恢复后从最近一次成功的 checkpoint 继续，没有从头再来。

## 七、清理

```bash
kubectl -n flink delete flinkdeployment streaming
helm uninstall flink-kubernetes-operator -n flink
kubectl delete namespace flink
```

CRD 是集群级的，`helm uninstall` **不会**删：

```bash
kubectl delete crd flinkdeployments.flink.apache.org flinksessionjobs.flink.apache.org
```

MinIO 里那份 checkpoint 也清掉（不然下次起作业会看到一堆旧 `chk-*`，容易误判）：

```bash
kubectl -n minio exec deploy/minio -- sh -c 'rm -rf /data/warehouse/flink'
```

节点上的 `/opt/flink-plugins/` **保留**，下次重做本教程直接能用。

一个坑：如果删除 CRD 时卡住（`kubectl get crd` 里一直是 `Terminating`），是残留的 FlinkDeployment 带着 finalizer 而 Operator 已经卸载，没人给它解：

```bash
kubectl -n flink patch flinkdeployment streaming --type=merge -p '{"metadata":{"finalizers":[]}}'
```

## 八、验收清单

- [ ] `kubectl get crd | grep flink` 有 2 个 CRD
- [ ] `wordcount` 的 `JOB STATUS` 是 `FINISHED`，TM 日志有 `2> (单词,次数)`
- [ ] `curl :8081/jobs/overview` 里 `streaming` 的 `state=RUNNING`、`tasks.running=2`
- [ ] MinIO 里 `/data/warehouse/flink/checkpoints/<jid>/chk-N` 存在
- [ ] 杀掉 TM 后新 Pod 自动出现，`chk-N` 的 N 继续增长
- [ ] 清理后 `kubectl get ns` 里没有 `flink`，CRD 也没了

## 附录 A：Operator 到底装了什么

`helm install` 之后集群里多了这些东西：

| 资源 | 作用 |
|---|---|
| `deployment/flink-kubernetes-operator` | 一个 Java 进程，watch 所有 FlinkDeployment |
| `crd/flinkdeployments.flink.apache.org` | 「一个 Flink 集群 + 一个作业」的声明式描述 |
| `crd/flinksessionjobs.flink.apache.org` | 「往已有集群塞作业」，本篇不用 |
| `serviceaccount/flink`（flink 命名空间） | Flink 的 JobManager 用它去创建 TaskManager Pod |
| `clusterrole/clusterrolebinding` | 授予创建 Pod/Service/ConfigMap 的权限 |

注意最后两行：**Flink 的 TM 不是 Operator 创建的，是 JobManager 自己调用 K8S API 创建的**。这就是为什么 `serviceAccount: flink` 不能省——省了 JobManager 就是普通权限，起不来 TM。这跟 Strimzi 管的 Kafka（broker Pod 由 operator 创建）是不同的架构，值得对照着记。

## 附录 B：Flink SQL 与 Flink CDC 为什么不在正文

本篇只验证到「Java 作业 + checkpoint」，SQL 和 CDC 留在这一节说明现状，避免你按网上的教程踩坑。

### B1. 这个镜像里 SQL Client 跑不起来（实测）

```bash
kubectl -n flink exec <jm-pod> -- bash -lc 'cd /opt/flink && ./bin/sql-client.sh -f /tmp/x.sql'
```

报：

```
java.lang.IllegalStateException: No ExecutorFactory found to execute the application.
```

原因有两层，实测确认：

1. 镜像的 `/opt/flink/lib` 里**没有 `flink-clients`**（只有 13 个 jar，官方镜像按 application 模式打包，不需要客户端）；
2. 把 `flink-clients-1.18.1.jar` 手动放进 `lib/` 后**仍然报同一个错**——因为 SQL Client 1.18 的 embedded 模式把语句交给内嵌的 SQL Gateway 执行，执行线程用的是「用户 jar 类加载器」，看不到 `lib/` 里的执行器工厂。

同理，直接起 SQL Gateway 也会缺 `address` 配置，而 `conf/flink-conf.yaml` 在 Pod 里是只读的 ConfigMap 挂载，改不了。

**结论**：想在这个镜像里跑 SQL，得换一条路，三条候选：

| 路线 | 做法 | 成本 |
|---|---|---|
| A. 自建 SQL 作业 jar | 用 `flink-sql-runner`（社区镜像）或自己写一个 `TableEnvironment` 入口，把 SQL 打进 jar，走 `FlinkDeployment` | 中，一次投入长期可用 |
| B. SQL Gateway 独立 Deployment | 单独起一个 Pod 跑 `sql-gateway.sh`，用 REST 提交语句 | 中，但 1.18 的 REST 接口要 4 步（建 session → 提交 → 查状态 → 取结果） |
| C. 换发行版镜像 | 用 `flink:1.18-scala_2.12` 完整发行版或自建镜像把 `flink-clients` 打进 `lib/` 并调整加载顺序 | 低，但要做镜像 |

本篇不选任何一条，因为**主线的下一步（07 Spark、08 Trino）已经能覆盖 SQL 场景**，Flink 的定位是「流式作业引擎」，Java 作业形态足以讲清 checkpoint 和自愈。

### B2. Flink CDC 的真实前置

如果后面要做「PG 变更实时入湖」，用 `flink-sql-connector-postgres-cdc`，除了 SQL 问题（见 B1），还要：

1. **PG 开逻辑复制**：`wal_level=logical`（教程 02 的 PG 默认是 `replica`），需要改 StatefulSet 的启动参数并重启 PG；
2. **复制账号**：`CREATE USER cdc WITH REPLICATION LOGIN PASSWORD '...'`；
3. **补 jar**：`flink-sql-connector-postgres-cdc-3.0.1.jar` 放到 `lib/`（跟本篇插件同样的 hostPath 套路）；
4. **slot 会占用磁盘**：`max_replication_slots` 要留够，作业停了不释放 slot 会把 PG 的 WAL 撑满。

这四步里第 1 步会重启 PG，影响 Iceberg / DolphinScheduler 的连接，所以要单独安排，不能在主线上顺手做。计划是 06b。

## 附录 C：常见坑

**1. `helm install` 报 `no matches for kind "Certificate"`**
没装 cert-manager。加 `--set webhook.create=false`。

**2. 作业一直 `RECONCILING`，Pod 起不来**
先 `kubectl -n flink describe pod`，八成是镜像拉不下来。这个镜像 1.2 GB，从 Harbor 拉第一次要等 1~2 分钟。

**3. `JOB STATUS` 长期显示 `CREATED` 但作业其实在跑**
Operator 的状态列有延迟，用 `curl :8081/jobs/overview` 判断，`state=RUNNING` 才是权威。

**4. `serviceAccount` 不写或写成 `default`**
JobManager 没权限创建 TM Pod，日志里是 `Forbidden: ... cannot create resource "pods"`。别自己建 SA，Chart 已经建好了 `flink`。

**5. checkpoint 报 `Could not find a file system implementation for scheme 's3'`**
s3 插件没进 `plugins/`。注意：放进 `lib/` 也能加载，但 Flink 官方推荐 `plugins/`，且 `lib/` 会和镜像自带的 `flink-s3-fs-presto` 抢实现。

**6. checkpoint 报 `Unable to load region` / `Access Denied`**
`AWS_REGION` 和 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` 三个 env 都要给。`s3.access-key` 写在 `flinkConfiguration` 里对 checkpoint 存储不一定生效，env 是兜底。

**7. `s3.endpoint` 写了节点 IP**
集群内必须写 `http://minio.minio.svc.cluster.local:9000`。节点 IP 在 Pod 里也能通，但绕了一圈 NAT，且换环境就失效。

**8. 杀 TM 后作业没恢复**
看 JobManager 日志里有没有 `Restarting`。默认重启策略是 `failure-rate`，短时间连续失败 3 次就会放弃；只杀一次 TM 是一定能恢复的。

**9. 删 CRD 卡在 `Terminating`**
残留 FlinkDeployment 带 finalizer，而 Operator 已卸载。用 `kubectl patch ... {"metadata":{"finalizers":[]}}` 手动解。

**10. 内存不够，TM Pod 一直 `Pending`**
一套 FlinkDeployment 默认要 1 GiB（JM）+ 1.5 GiB（TM）。两个作业同时开会占 5 GiB，worker 各 9.58 GiB 时建议一次只跑一个。

## 附录 D：本篇与 03 Kafka 的架构差异（对照记）

| | 03 Kafka（Strimzi） | 06 Flink（Operator） |
|---|---|---|
| CR 描述什么 | 一个 Kafka 集群（broker 数量、存储） | 一个 Flink 集群 **+ 一个作业** |
| 谁创建 worker Pod | Operator | **JobManager 自己**（调 K8S API） |
| 需要 ServiceAccount | 不需要（Operator 有权限） | **必须**（`serviceAccount: flink`） |
| 作业结束后的状态 | broker 一直跑 | `FINISHED`，Pod 还在但没作业 |

这两套 Operator 虽然都叫 operator，但**职责边界不一样**：Strimzi 是「替你在集群外管」，Flink Operator 是「给你一个跑起来的环境，剩下的 Flink 自己管」。理解这一点，后面排查问题时能少走很多弯路。
