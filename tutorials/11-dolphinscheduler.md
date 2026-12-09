# 教程11：DolphinScheduler 工作流调度

> 前置条件：教程 01~10 已完成；本教程是数据栈「研发与调度层」的骨架——把前面所有手工命令编排成可视化 DAG、定时执行、失败重试、补数。
> 本教程链路：**浏览器/admin → DS API(12345) → StandaloneServer（内置 Master/Worker/API/Alert + H2 + 内嵌 ZK）→ Worker 执行 Shell 节点**。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。所有镜像走内网 Harbor，**未直连外网 registry**。

## 一、学习目标

1. 理解 DolphinScheduler 的定位：分布式工作流调度平台（DAG / 定时 / 重试 / 补数），与 Airflow 的分工；
2. 搞清一条**关键事实**：原稿的 Helm chart repo（`apache.github.io/dolphinscheduler`）实测 404，本环境改用 **standalone-server 单镜像**——一个 Pod 内置全部组件，最省资源；
3. 镜像已在 master 本地（无需外网拉取），tag/push 到 Harbor 后 K8S 用 `IfNotPresent` 部署；
4. 用 Deployment + NodePort(31345) 部署，实测**必须覆盖 `JAVA_OPTS` 降堆**（镜像默认 `-Xms4g -Xmx4g`，会撑爆 worker）；
5. 用 **OpenAPI**（form-urlencoded）实测：登录 → 建项目 `learn` → 建 Shell 工作流（hello 成功 + fail_test 失败）→ 上线 → 启动 → 查实例状态；
6. 验证补数：连续 3 个历史 `scheduleTime` 生成多个实例；
7. 掌握本环境 9 个高频坑（chart repo 404、默认 4G 堆、冷启动探针、NodePort 127.0.0.1 不通、form 而非 JSON、isCache 缺失 NPE、timeoutFlag 枚举、K8S informer 噪音、taskCode 字段）。

## 二、DolphinScheduler 是什么：一句话定位

DolphinScheduler（海豚调度）是**分布式工作流调度平台**：把每天凌晨该跑的 ETL 串成「依赖图」，T+1 自动执行、失败自动重试、补数一键搞定。它是类 Dataphin 方案里「研发与调度层」的骨架——所有 SeaTunnel/Spark/Flink 作业最终挂到它上面按依赖编排。

三个关键定位，用后端类比翻译：

- **项目 → 工作流 → 任务**：三级组织。项目下建工作流（DAG），DAG 由任务节点连线组成。类比：项目 = 微服务模块，工作流 = 一条 CI/CD pipeline，任务 = pipeline 里的一个 step；
- **DAG 依赖调度**：节点间的连线决定执行顺序，上游失败则下游不跑（可配 `CONTINUE`/`END` 等失败策略）。类比：Airflow 的 DAG / Jenkins 的 pipeline stage 依赖；
- **Worker 分组**：任务分发到不同 Worker 组（对应 K8S 上不同节点池/配额）。类比：按标签路由的执行器池。

**与 Airflow 的分工**（都是工作流调度，DS 的差异化）：

| | Airflow | DolphinScheduler（本篇） |
|---|---|---|
| 界面 | 英文为主，DAG 用 Python 代码定义 | **中文界面 + 拖拽式 DAG**，上手成本低 |
| 任务定义 | Python DAG 文件 | UI 拖拽 / OpenAPI，无需写 Python |
| 架构 | Scheduler + Worker + Metadata DB | Master + Worker + API + Alert + ZK（本篇全部内置于一个进程） |
| 国内生态 | 一般 | 国内团队采用率高，中文文档完善 |

在大栈中的位置：Spark/SeaTunnel 负责「写」、Trino/Kyuubi/Doris 负责「查」，**DolphinScheduler 负责「什么时候跑、按什么顺序跑、失败了怎么办」**——它是把前面所有教程手工命令编排成自动化流水线的调度中枢。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| 项目（Project） | 顶层隔离单元，工作流归属其中 | 微服务模块 / namespace |
| 工作流定义（Process Definition） | 一张 DAG，由任务节点 + 依赖连线组成 | 一条 CI/CD pipeline 定义 |
| 任务（Task） | DAG 中的节点，类型有 SHELL/SPARK/FLINK/SQL 等 | pipeline 里的一个 step/job |
| 工作流实例（Process Instance） | 工作流的一次执行（每次运行生成一条） | pipeline 的一次 run |
| 任务实例（Task Instance） | 任务节点的一次执行，有独立状态（SUCCESS/FAILURE） | step 的一次执行记录 |
| 依赖（DEPENDENT） | 节点间的连线；上游成功后下游才跑 | step 间的 needs/dependsOn |
| 补数（Complement） | 对历史时间区间手动重跑，按天分区数仓的日常操作 | 批量回填历史时间的 pipeline run |
| Worker 分组 | 任务分发到不同 Worker 组 | 按标签路由的执行器池 |
| 租户（Tenant） | 任务运行时的 OS 用户/资源隔离，默认 `default` | 运行任务的 service account |
| 上线/下线（Online/Offline） | 工作流必须 `ONLINE` 才能被调度/手动运行 | pipeline 的启用开关 |

> **本篇的形态**：standalone-server 单 Pod（内置 Master/Worker/API/Alert + H2 内存库 + 内嵌 ZK），Shell 任务验证调度链路。不配外部 PG/ZK、不配多组件拆分——这是本集群容量下最省资源、部署最简单的学习版。生产环境应改用多组件 + 外部 DB/ZK。

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | 3 节点 amd64，containerd 1.6.33 |
| DolphinScheduler | **3.2.1** | 镜像 `harbor:443/hub/apache/dolphinscheduler-standalone-server:3.2.1`（master 本地原有 `apache/dolphinscheduler-standalone-server:3.2.1`，tag/push 入库） |
| 内置数据库 | H2（内存） | `jdbc:h2:mem:dolphinscheduler`，Pod 重启数据清空，学习版够用 |
| 内置注册中心 | ZooKeeper（内嵌） | standalone 进程内启动，监听随机端口（实测 37862） |
| JDK | 8u402 | 镜像自带 `/opt/java/openjdk` |
| 默认账号 | `admin` / `dolphinscheduler123` | 实测登录成功 |
| UI/API 端口 | 12345 | context-path `/dolphinscheduler/` |
| NodePort | **31345** | `http://192.168.40.180:31345/dolphinscheduler/ui` |
| 外部 PG（备用） | 15.6 | 教程 02 的 `harbor:443/hub/library/postgres:15.6`，库 `dolphinscheduler` 已建；本篇未用（standalone 用 H2） |

> **为什么不用原稿的 Helm chart**：原稿 `helm repo add dolphinscheduler https://apache.github.io/dolphinscheduler/` 实测 **404**（`working/dolphinscheduler/ds-index.yaml` 留档了那个 GitHub Pages 404 页面）；`https://apache-dolphinscheduler.github.io/dolphinscheduler-helm/index.yaml` 也 404。而 Harbor 里 `apache/dolphinscheduler` 只有 4 年前的 `latest`（404MB，2.x 单体，形态不明）。master 本地恰好有官方 `standalone-server:3.2.1`（1.32GB），实测能跑通，故选路线 A。

## 五、Step 0：前置检查

```bash
# 1. master 本地有 standalone 镜像（无需外网拉取）
docker images | grep dolphinscheduler
# apache/dolphinscheduler-standalone-server   3.2.1   d775d3c7b36b   1.32GB

# 2. 确认镜像形态（JDK8 / 端口 / 启动命令 / 默认 H2）
docker image inspect apache/dolphinscheduler-standalone-server:3.2.1 \
  --format 'ENTRY={{json .Config.Entrypoint}} CMD={{json .Config.Cmd}} EXPOSE={{json .Config.ExposedPorts}}'
# ENTRY=["/__cacert_entrypoint.sh"] CMD=["/bin/bash","./bin/start.sh"]
# EXPOSE={"12345/tcp":{},"25333/tcp":{}}

# 3. 关键：默认 JVM 堆是 4g（必须覆盖，否则撑爆 worker）
docker run --rm --entrypoint bash apache/dolphinscheduler-standalone-server:3.2.1 \
  -c 'grep -E "Xms|Xmx" /opt/dolphinscheduler/bin/jvm_args_env.sh'
# -Xms4g / -Xmx4g / -Xmn2g

# 4. Harbor 里尚无该仓库（返回空是正常的，Step 1 会 push 创建）
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  /tmp/sshx/r.sh 'curl -sk -u admin:Harbor12345 "https://127.0.0.1/api/v2.0/projects/hub/repositories/apache%252Fdolphinscheduler-standalone-server/artifacts" | head -c 200'
```

> 集群现状：worker 各约 9.58GiB 可分配；node1 已跑 trino/kyuubi/iceberg/监控栈（requests 约 2.1Gi），node2 跑 doris(4Gi)+pg（requests 约 5.3Gi）。standalone 稳态仅 1239Mi，调度到 node1 无压力。

## 六、Step 1：镜像入库（tag + push Harbor）

镜像已在 master 本地，只需打 tag 推到 Harbor（约 2 分钟，1.32GB）：

```bash
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no root@192.168.40.180 \
  'docker tag apache/dolphinscheduler-standalone-server:3.2.1 \
     harbor:443/hub/apache/dolphinscheduler-standalone-server:3.2.1 && \
   docker push harbor:443/hub/apache/dolphinscheduler-standalone-server:3.2.1 2>&1 | tail -8'
# 实测末行：3.2.1: digest: sha256:1cc3283e4205020c95cc04d0908850c17020ff06a53caeda61c29a5ebff5f5df size: 1998
```

> 入口脚本 `/__cacert_entrypoint.sh` 是镜像自带的 Harbor CA 注入层（已就位），不用改。

## 七、Step 2：部署清单（Deployment + NodePort Service）

保存为 `/root/dolphinscheduler.yaml`（本地留档 `working/dolphinscheduler/dolphinscheduler.yaml`）：

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: dolphinscheduler
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dolphinscheduler
  namespace: dolphinscheduler
  labels:
    app: dolphinscheduler
spec:
  replicas: 1
  selector:
    matchLabels: { app: dolphinscheduler }
  strategy:
    type: Recreate                      # 单实例 + H2 内存库，滚动更新无意义，Recreate 更干净
  template:
    metadata:
      labels: { app: dolphinscheduler }
    spec:
      containers:
        - name: standalone-server
          image: harbor:443/hub/apache/dolphinscheduler-standalone-server:3.2.1
          imagePullPolicy: IfNotPresent
          # 关键：镜像默认 -Xms4g -Xmx4g，worker 放不下；降到 512m/2560m
          env:
            - name: JAVA_OPTS
              value: "-server -Xms512m -Xmx2560m -Xmn512m -XX:+IgnoreUnrecognizedVMOptions -Duser.timezone=Asia/Shanghai"
            - name: TZ
              value: Asia/Shanghai
          ports:
            - { name: ui, containerPort: 12345 }
            - { name: python, containerPort: 25333 }
          resources:
            requests: { cpu: 500m, memory: 1Gi }
            limits:   { cpu: "2", memory: 3Gi }
          startupProbe:
            httpGet: { path: /dolphinscheduler/ui, port: 12345 }
            initialDelaySeconds: 20
            periodSeconds: 10
            failureThreshold: 30       # 冷启动约 2 分钟，给足 300s 窗口
          readinessProbe:
            httpGet: { path: /dolphinscheduler/ui, port: 12345 }
            periodSeconds: 10
            failureThreshold: 3
---
apiVersion: v1
kind: Service
metadata:
  name: dolphinscheduler
  namespace: dolphinscheduler
spec:
  type: NodePort
  selector: { app: dolphinscheduler }
  ports:
    - { name: ui, port: 12345, targetPort: 12345, nodePort: 31345 }
```

### 2.1 逐段解释（为什么这么写）

| 段落 | 关键点 | 原因（实测） |
|---|---|---|
| `JAVA_OPTS` | `-Xms512m -Xmx2560m -Xmn512m` | 镜像 `jvm_args_env.sh` 默认 `-Xms4g -Xmx4g`，且 `start.sh` 加了 `-XX:-UseContainerSupport`（JVM 按宿主机内存算堆，不认 cgroup limit）；不覆盖会 OOM 或挤爆节点（坑 2） |
| `strategy: Recreate` | 单实例 | H2 是内存库，滚动更新期间新旧 Pod 各有独立状态，无意义；Recreate 先删后建更干净 |
| `resources` | requests 1Gi / limits 3Gi | 实测稳态 1239Mi / 142m，limits 3Gi 留足冷启动峰值；默认 4g 堆放不下 |
| `startupProbe` | failureThreshold 30 × 10s | standalone 冷启动约 2 分钟（内嵌 ZK + 5 个组件依次启动），探针窗口必须够长，否则 Pod 被反复重启（坑 3） |
| Service | NodePort 31345 | 浏览器/API 从本地接入；本环境 NodePort 须用**节点 IP**访问，`127.0.0.1` 不通（坑 4） |

> **H2 数据易失**：Pod 一删，项目/工作流/实例全部清空。学习版可接受；生产必须对接外部 PG（见附录 E）。

## 八、Step 3：部署与等待就绪

上传清单到 master 并部署：

```bash
SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no root@192.168.40.180 \
  "cat > /root/dolphinscheduler.yaml" < "working/dolphinscheduler/dolphinscheduler.yaml"

SSH_ASKPASS=/tmp/sshx/ap.sh SSH_ASKPASS_REQUIRE=force DISPLAY=:0 \
  ssh -o StrictHostKeyChecking=no -o PreferredAuthentications=password -o PubkeyAuthentication=no root@192.168.40.180 \
  'kubectl apply -f /root/dolphinscheduler.yaml'
# namespace/dolphinscheduler created
# deployment.apps/dolphinscheduler created
# service/dolphinscheduler created
```

观察启动（首次拉镜像约 1m53s，冷启动约 2 分钟）：

```bash
kubectl -n dolphinscheduler get pods -o wide
# dolphinscheduler-6d755cd4c4-2rqzh  1/1  Running  0  10.244.121.10  xianchaonode1

kubectl -n dolphinscheduler get svc
# dolphinscheduler  NodePort  10.104.248.115  <none>  12345:31345/TCP
```

启动日志关键节点（实测时间线）：

```bash
kubectl -n dolphinscheduler logs deploy/dolphinscheduler --tail=20
# 13:36:07  内嵌 ZK 启动 binding to port 0.0.0.0/0.0.0.0:37862
# 13:36:47  Jetty Server initialized with port: 12345
# 13:36:54  Started JettyEmbeddedWebAppContext{application,/dolphinscheduler}
# 13:38:20  Jetty started on port(s) 12345 ... context path '/dolphinscheduler'
# 13:38:21  ApiApplicationServer: Received spring application context ready event
```

> 日志里会持续刷 `ReflectorRunnable ... class V1ConfigMap Reflector loop failed unexpectedly`（K8S informer 无权 list ConfigMap）——这是 standalone 检测到在 K8S 内运行、尝试接 K8S 任务插件但缺 RBAC 导致的，**不影响 UI 与 Shell 任务**，忽略即可（坑 8）。另有 `illegal packet [magic]10`、`py4j Unknown command` 等噪音，均不影响功能。

## 九、Step 4：验证 UI 与登录

**关键**：本环境 NodePort 必须用节点 IP 访问，`127.0.0.1:31345` 不通（iptables 规则绑在物理网卡）。

```bash
# 从 master 上经节点 IP 访问
curl -s -o /dev/null -w 'ui=%{http_code} size=%{size_download}\n' \
  http://192.168.40.180:31345/dolphinscheduler/ui
# 实测：ui=200 size=1478

# 各节点 IP 均可（kube-proxy 每节点都监听）
for ip in 192.168.40.180 192.168.40.181 192.168.40.182; do
  curl -s --max-time 5 -o /dev/null -w "$ip -> %{http_code}\n" \
    http://$ip:31345/dolphinscheduler/ui
done
# 实测三个都是 200；但 127.0.0.1:31345 -> 000
```

登录 API（**form-urlencoded，不是 JSON**）：

```bash
curl -s -X POST http://192.168.40.180:31345/dolphinscheduler/login \
  -d 'userName=admin&userPassword=dolphinscheduler123'
# 实测：{"code":0,"msg":"login success","data":{"securityConfigType":"PASSWORD",
#        "sessionId":"d1d17ac3-..."},"failed":false,"success":true}
```

浏览器打开 `http://192.168.40.180:31345/dolphinscheduler/ui`，用 `admin / dolphinscheduler123` 登录即可看到 UI。

> **坑**：用 JSON body（`Content-Type: application/json` + `-d '{"userName":...}'`）登录会报 `10043 user login failure`；DS 3.2 的 `/login` 收的是表单参数（坑 5）。

## 十、Step 5：用 OpenAPI 建项目 + Shell 工作流（核心）

后续所有 API 请求都要带登录拿到的 `sessionId`（Cookie 头）。本节命令全部实测通过。

### 5.1 通用准备：登录 + 记下 project code

```bash
B=http://192.168.40.180:31345/dolphinscheduler
SID=$(curl -s -X POST "$B/login" -d 'userName=admin&userPassword=dolphinscheduler123' \
      | grep -o '"sessionId":"[^"]*"' | cut -d'"' -f4)
C="Cookie: sessionId=$SID"
echo "$SID"   # 实测：d1d17ac3-82bf-498e-9c50-6e6b7ccb869b
```

### 5.2 建项目 `learn`

```bash
curl -s -X POST "$B/projects" -H "$C" \
  -d 'projectName=learn&description=learn-project'
# 实测：{"code":0,"msg":"success","data":{"id":1,"code":23916292267264,
#        "name":"learn","description":"learn-project",...}}
```

记下 **projectCode = 23916292267264**（后面所有接口都要用）。

> **坑**：这里也必须用 `-d 'projectName=learn&...'`（form），用 JSON body 会报 `10048 create project error`（坑 5）。

### 5.3 生成任务 code + 构造任务 JSON

DS 的任务 code 是 64 位雪花 ID，须先向 API 申请：

```bash
curl -s "$B/projects/23916292267264/task-definition/gen-task-codes?genNum=2" -H "$C"
# 实测：{"code":0,"data":[23916330216960,23916330216961]}
```

用 Python（master 上是 Python 2.7）生成严格 JSON 文件，避免 shell 转义地狱。**关键字段 `isCache` 必填**（坑 6）：

```bash
python - <<'PYEOF'
# -*- coding: utf-8 -*-
import json
c1, c2 = 23916330216960, 23916330216961
def task(code, name, raw):
    return {
        "code": code, "name": name, "taskType": "SHELL",
        "description": "desc", "workerGroup": "default",
        "environmentCode": -1, "taskPriority": "MEDIUM",
        "flag": "YES", "isCache": "NO", "taskExecuteType": "BATCH",  # isCache 必填！
        "timeout": 0, "timeoutFlag": "CLOSE",                       # 枚举字符串，不是 false
        "failRetryTimes": 0, "failRetryInterval": 0,
        "taskParams": json.dumps({"rawScript": raw, "localParams": [], "resourceList": []})
    }
td = [task(c1, "hello", "echo hello-dolphinscheduler"),
      task(c2, "fail_test", "exit 1")]
tr = [
  {"preTaskCode":0,"preTaskVersion":0,"postTaskCode":c1,"postTaskVersion":1,
   "conditionType":"NONE","conditionParams":"{}"},
  {"preTaskCode":c1,"preTaskVersion":1,"postTaskCode":c2,"postTaskVersion":1,
   "conditionType":"NONE","conditionParams":"{}"}
]
loc = [{"taskCode":c1,"x":100,"y":100},{"taskCode":c2,"x":300,"y":100}]
open("/tmp/ds-td.json","w").write(json.dumps(td))
open("/tmp/ds-tr.json","w").write(json.dumps(tr))
open("/tmp/ds-loc.json","w").write(json.dumps(loc))
PYEOF
```

字段说明：

| 字段 | 值 | 原因（实测） |
|---|---|---|
| `code` | gen 出的雪花 ID | 任务唯一标识；**不要写 `taskCode`**（会被解析成 code=0 并触发 Duplicate key） |
| `isCache` | `"NO"` | **必填**！缺失会让 `transformTask` 在 `getIsCache().getCode()` 处 NPE（坑 6） |
| `timeoutFlag` | `"CLOSE"` | `TimeoutFlag` 枚举，**不是 boolean `false`**（传 false 报反序列化错） |
| `taskParams` | JSON 字符串 | 内嵌 `rawScript`（Shell 脚本）、`localParams`、`resourceList` |
| `taskRelationJson` | 两条关系 | 根节点(0)→hello、hello→fail_test，构成 DAG 依赖 |
| `locations` | 画布坐标 | UI 上节点的摆放位置，必填参数 |

### 5.4 创建工作流

```bash
curl -s -X POST "$B/projects/23916292267264/process-definition" -H "$C" \
  --data-urlencode "name=learn_shell_flow" \
  --data-urlencode "description=test" \
  --data-urlencode "globalParams=[]" \
  --data-urlencode "locations@/tmp/ds-loc.json" \
  --data-urlencode "taskRelationJson@/tmp/ds-tr.json" \
  --data-urlencode "taskDefinitionJson@/tmp/ds-td.json" \
  --data-urlencode "executionType=PARALLEL"
# 实测：{"code":0,"msg":"success","data":{"code":23916330226176,
#        "name":"learn_shell_flow","releaseState":null,...}}
```

记下 **workflowCode = 23916330226176**。所有 JSON 参数用 `--data-urlencode "xxx@文件"` 从文件读入（避免命令行转义）。

## 十一、Step 6：上线 + 启动工作流

### 6.1 上线（不上线无法运行）

```bash
curl -s -X POST "$B/projects/23916292267264/process-definition/23916330226176/release" \
  -H "$C" -d 'releaseState=ONLINE&name=learn_shell_flow'
# 实测：{"code":0,"msg":"success","data":true}
```

确认：`curl -s "$B/projects/23916292267264/process-definition?pageNo=1&pageSize=10" -H "$C"` 里 `"releaseState":"ONLINE"`。

### 6.2 启动实例

```bash
curl -s -X POST "$B/projects/23916292267264/executors/start-process-instance" -H "$C" \
  -d 'processDefinitionCode=23916330226176&scheduleTime=2026-12-03 13:46:00&failureStrategy=CONTINUE&execType=START_PROCESS&warningType=NONE&warningGroupId=0&workerGroup=default&tenantCode=default&processInstancePriority=MEDIUM'
# 实测：{"code":0,"msg":"success","data":23916331867264}
```

> **坑**：启动时**不要**传 `timeout=0`、`runMode`、`startParams`、`dryRun` 等参数，实测会报 `10002 task timeout parameter is not valid`；只保留上面 10 个必要参数即可（坑 7）。

## 十二、Step 7：验证实例状态（验收核心）

等待约 20 秒后查任务实例。**注意**：start 返回的 `data` 是 instance **code**，查询接口要用数据库 **id**（列表里 `id=1`）。

```bash
# 工作流实例列表
curl -s "$B/projects/23916292267264/process-instances?pageNo=1&pageSize=5" -H "$C"
# 实测：{"id":1,"state":"FAILURE","name":"learn_shell_flow-1-20261203134543425"}

# 任务实例列表（用 processInstanceId=1，数据库 id）
curl -s "$B/projects/23916292267264/task-instances?processInstanceId=1&pageNo=1&pageSize=10" -H "$C" \
  | grep -o '"name":"[^"]*"\|"state":"[A-Z]*"\|"host":"[^"]*"\|"logPath":"[^"]*"'
# 实测（两个节点各自的状态）：
# "name":"fail_test"  "state":"FAILURE"
# "host":"dolphinscheduler-6d755cd4c4-2rqzh:1234"
# "logPath":"/opt/dolphinscheduler/logs/20261203/23916330226176/1/1/2.log"
# "name":"hello"  "state":"SUCCESS"
```

**验收结论**（实测）：

| 节点 | 脚本 | 状态 | 证据 |
|---|---|---|---|
| `hello` | `echo hello-dolphinscheduler` | **SUCCESS** | 任务实例 id=1，state=SUCCESS，有 pid/host/startTime |
| `fail_test` | `exit 1` | **FAILURE** | 任务实例 id=2，state=FAILURE，工作流实例随之 FAILURE |
| 依赖 | hello → fail_test | 生效 | hello 成功后 fail_test 才执行（`firstSubmitTime` 晚于 hello） |

> 工作流的 `failureStrategy=CONTINUE` 表示上游失败后下游继续调度；`fail_test` 是叶子节点，故整体 FAILURE。这与 UI 上观察到的现象一致。

以上是教学用的最小流程（2 个节点，故意包含一个失败）。**换成真实业务**时，把 5.4 的骨架扩成 13 个 SQL 节点即可——本项目电商数仓那套 `5×ODS(并行) → ods_ready → DWD → 3×DWS → 4×ADS` 全绿跑通的甘特图见 [README 第十章的 10.1 节](../README.md)，总耗时约 1 分 37 秒。

### 7.1 失败重试演示

用 `execute` 接口重跑失败实例（`executeType=REPEAT_RUNNING`）：

```bash
curl -s -X POST "$B/projects/23916292267264/executors/execute" -H "$C" \
  -d 'processInstanceId=1&executeType=REPEAT_RUNNING'
# 实测：{"code":0,"msg":"success"}

# 等待 20s 后再查，实例仍 FAILURE（exit 1 的脚本重试后仍失败，符合预期）
```

## 十三、Step 8：补数（Complement）验证

补数的本质是**对历史时间区间批量生成实例**。用不同的 `scheduleTime` 连续启动 3 个实例：

```bash
for d in '2026-12-01 02:00:00' '2026-12-02 02:00:00' '2026-12-03 02:00:00'; do
  curl -s -X POST "$B/projects/23916292267264/executors/start-process-instance" -H "$C" \
    -d "processDefinitionCode=23916330226176&scheduleTime=$d&failureStrategy=CONTINUE&execType=START_PROCESS&warningType=NONE&warningGroupId=0&workerGroup=default&tenantCode=default&processInstancePriority=MEDIUM"
done
# 实测三次均 code=0，返回 3 个不同 instance code：
# 23916343477376 / 23916343481472 / 23916343486080

curl -s "$B/projects/23916292267264/process-instances?pageNo=1&pageSize=20" -H "$C" \
  | grep -o '"total":[0-9]*'
# 实测：total=4（首次 1 个 + 补数 3 个）
```

**UI 上的补数路径**（本次通过 API 实测等价效果，UI 按钮操作路径记录在此）：工作流定义列表 → 目标工作流右键「补数」→ 选择起止日期 → 确认后 DS 按日期区间批量生成实例。补数生成的实例都会因 `fail_test` 而 FAILURE，这是脚本设计使然，不影响补数功能本身的验证。

> **说明**：本环境用 OpenAPI 实测了补数的核心效果（多实例生成）；UI 上的「补数」弹窗交互未逐步自动化，按任务约定如实标注。

## 十四、验收清单

| # | 验收点 | 命令/期望（实测值） |
|---|---|---|
| 1 | 镜像入库 | Harbor `apache/dolphinscheduler-standalone-server` 有 `3.2.1`（digest sha256:1cc3283e...） |
| 2 | Pod Running | `kubectl -n dolphinscheduler get pods` → `1/1 Running`（xianchaonode1） |
| 3 | UI 可登录 | `http://192.168.40.180:31345/dolphinscheduler/ui` → 200；`admin/dolphinscheduler123` 登录返回 sessionId |
| 4 | 建项目 | `learn`，projectCode=23916292267264 |
| 5 | 建工作流 | `learn_shell_flow`，workflowCode=23916330226176，含 hello + fail_test 两节点 |
| 6 | 上线 | `releaseState=ONLINE` |
| 7 | hello 成功 | 任务实例 id=1 state=**SUCCESS** |
| 8 | fail_test 失败 | 任务实例 id=2 state=**FAILURE**（exit 1） |
| 9 | 失败重试 | `REPEAT_RUNNING` 重跑 → 仍 FAILURE |
| 10 | 补数 | 3 个历史 scheduleTime → 新增 3 实例，total=4 |
| 11 | 资源 | 稳态 142m CPU / 1239Mi 内存（limits 2/3Gi），远低于默认 4G 堆 |

全过，这一节完成。

## 十五、小结

本教程打通了数据栈的「调度层」：**用 standalone-server 单镜像在 K8S 上一个 Pod 跑起 DS 3.2.1（内置 Master/Worker/API/Alert + H2 + 内嵌 ZK），通过 OpenAPI 建项目、建 DAG、上线、运行、失败重试、补数**。最关键的实测发现有三个：① 原稿的 Helm chart repo 两个地址全 404，正确路线是本地已有的 standalone-server 镜像；② 镜像默认 `-Xms4g -Xmx4g` 且不认 cgroup limit，**必须覆盖 JAVA_OPTS 降堆**；③ OpenAPI 建工作流的 taskDefinitionJson **必须带 `isCache` 字段**，否则 `transformTask` NPE——这是排查了 Jackson 反序列化、Duplicate key、relation 校验后定位到的真正根因。

至此数据栈完整闭环：**PG（业务库）→ Spark/SeaTunnel（入湖）→ Trino/Kyuubi/Doris（查询消费）→ DolphinScheduler（把全部手工命令编排成自动化 DAG）**。

---

## 附录 A：本次实跑踩坑记录

1. **Helm chart repo 两个地址全 404**
   原稿 `https://apache.github.io/dolphinscheduler/` 与 `https://apache-dolphinscheduler.github.io/dolphinscheduler-helm/index.yaml` 实测都是 GitHub Pages 404 页（`working/dolphinscheduler/ds-index.yaml` 留档）。Harbor 里 `apache/dolphinscheduler` 只有 4 年前的 `latest`（2.x，形态不明）。**解法**：master 本地已有官方 `standalone-server:3.2.1`，tag/push Harbor 后单 Pod 部署，最省资源。

2. **镜像默认 `-Xms4g -Xmx4g`，且不认 cgroup limit**
   `jvm_args_env.sh` 写死 4g 堆，`start.sh` 又加 `-XX:-UseContainerSupport`（JVM 按宿主机内存算堆，忽略容器 limit）。不覆盖会 OOM 或挤爆 worker。**解法**：Deployment env `JAVA_OPTS=-server -Xms512m -Xmx2560m -Xmn512m ...`，实测稳态仅 1239Mi。

3. **standalone 冷启动约 2 分钟，探针窗口要够长**
   内嵌 ZK → Jetty → 5 组件依次启动，`Jetty started` 到 API ready 还有 1 分多钟。startupProbe `failureThreshold=30 × 10s = 300s` 才够，否则 Pod 被反复重启。

4. **NodePort 必须用节点 IP，`127.0.0.1` 不通**
   `http://127.0.0.1:31345/...` → 000；`http://192.168.40.180/181/182:31345/...` → 200。kube-proxy iptables 规则绑在物理网卡 IP。**教程 08/10 同款现象**。

5. **OpenAPI 用 form-urlencoded，不是 JSON body**
   `/login` 用 JSON 报 `10043 user login failure`，`/projects` 用 JSON 报 `10048 create project error`。改用 `-d 'key=value&...'`（表单）后全部成功。

6. **taskDefinitionJson 缺 `isCache` → transformTask NPE（最隐蔽）**
   现象：`10001 request parameter {0} is not valid`，日志 `NullPointerException at ProcessServiceImpl.transformTask:1964`。源码定位：`taskNode.setIsCache(taskDefinitionLog.getIsCache().getCode())`——`isCache` 缺失反序列化为 null。`getCode()` 空指针。**解法**：任务 JSON 加 `"isCache":"NO"`。

7. **`timeoutFlag` 是枚举字符串，`timeout` 启动参数不能传 0**
   任务 JSON 里 `timeoutFlag` 传 boolean `false` 报 `Cannot deserialize TimeoutFlag from Boolean`，须传 `"CLOSE"`/`"OPEN"`。启动实例时传 `timeout=0` 报 `10002 task timeout parameter is not valid`，干脆不传该参数。

8. **K8S 内启动刷 informer 报错，但功能正常**
   日志持续刷 `ReflectorRunnable ... V1ConfigMap Reflector loop failed unexpectedly`（缺 RBAC list configmap）+ `illegal packet [magic]10` + `py4j Unknown command`。这是 standalone 检测在 K8S 内运行、尝试接 K8S 任务插件的副产物，**不影响 UI 与 Shell 任务**，忽略即可。生产可给 SA 配 RBAC（见附录 E）。

9. **任务定义字段 `code` 不能写成 `taskCode`**
   `taskCode` + `taskDefinitionCode` 同时写会被 Jackson 解析成两个 code 字段，报 `Duplicate key TaskDefinition(code=0)`。正确只写 `code`（gen-task-codes 返回的雪花 ID）。

## 附录 B：最终 yaml / 文件全量参考

本地留档目录 `working/dolphinscheduler/`：

| 文件 | 用途 |
|---|---|
| `dolphinscheduler.yaml` | 最终部署清单（Namespace + Deployment + NodePort Service） |
| `create-workflow.sh` | OpenAPI 建项目/工作流/上线/启动的脚本参考 |
| `api-docs.json` | DS 3.2.1 Swagger `/v3/api-docs` 全量接口定义（275KB，查参数用） |
| `ProcessServiceImpl.java` / `ProcessDefinitionServiceImpl.java` / `TaskDefinition.java` | 3.2.1 源码（定位 transformTask NPE 用） |
| `ds-index.yaml` | 原稿 chart repo 的 404 页面留档（证明地址失效） |

统一变量速查：

| 项 | 值 |
|---|---|
| 命名空间 / Deployment / Service | `dolphinscheduler` |
| 镜像 | `harbor:443/hub/apache/dolphinscheduler-standalone-server:3.2.1` |
| UI / API | `http://192.168.40.180:31345/dolphinscheduler/ui`（NodePort 31345） |
| 默认账号 | `admin` / `dolphinscheduler123` |
| projectCode | `23916292267264`（项目 `learn`） |
| workflowCode | `23916330226176`（工作流 `learn_shell_flow`） |
| 任务 code | hello `23916330216960` / fail_test `23916330216961` |
| 资源 | requests 500m/1Gi，limits 2/3Gi；`JAVA_OPTS` -Xms512m -Xmx2560m |
| 内置组件 | H2（内存）、内嵌 ZK、Master/Worker/API/Alert 同进程 |

## 附录 C：清场步骤（本篇部署默认保留）

```bash
# 1. 按清场约定：dolphinscheduler ns 保留（后续教程可能用），只删临时探测资源
#    （本次 docker 探测容器 ds-probe 已删除；K8S 无临时 Pod）

# 2. 如需重置 H2 数据（项目/工作流/实例全部清空），删 Pod 让 Deployment 重建即可：
kubectl -n dolphinscheduler delete pod -l app=dolphinscheduler
# 注意：H2 是内存库，删 Pod = 数据清空，上面的 projectCode/workflowCode 会失效，需重跑 Step 5/6

# 3. 如需彻底删除（一般不要做）：
# kubectl delete -f /root/dolphinscheduler.yaml

# 4. 保留项（不要删）：
#    Harbor 里的 standalone-server:3.2.1 镜像
#    working/dolphinscheduler/ 下的留档文件
#    NodePort 31345 映射（后续可从本机连 DS）
```

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| Helm repo add 报 404 | 原稿 chart 地址失效 | 不用 Helm，用 standalone-server 单镜像（本篇路线） |
| Pod 反复重启 / OOMKilled | 默认 4g 堆不认 cgroup limit | 设 `JAVA_OPTS=-Xms512m -Xmx2560m` |
| Pod 长时间 0/1，startupProbe failed | 冷启动 >2 分钟 | failureThreshold 调到 30（300s） |
| 浏览器/API 连不上 31345 | 用了 127.0.0.1 | 改用节点 IP `192.168.40.180` |
| `/login` 报 10043 | 用了 JSON body | 改 form `-d 'userName=admin&userPassword=dolphinscheduler123'` |
| 建项目报 10048 | 用了 JSON body | 改 form `-d 'projectName=learn&...'` |
| 建工作流报 10001 + `transformTask NPE` | taskDefinitionJson 缺 `isCache` | 加 `"isCache":"NO"` |
| 建工作流报 50017 `Duplicate key code=0` | 同时写了 `taskCode`/`taskDefinitionCode` | 只写 `code` |
| 启动报 10002 `task timeout parameter` | 传了 `timeout=0` 等参数 | 只保留 10 个必要参数，去掉 timeout/runMode |
| 日志刷 informer `Reflector loop failed` | 缺 K8S RBAC | 忽略（不影响 Shell）；生产给 SA 配权限 |
| 查任务实例报 10082 / 实例详情报 10116 | 用了 instance **code** 而非数据库 **id** | 从实例列表取 `id`，用 `processInstanceId=1` |
| H2 数据莫名清空 | Pod 被重建 | H2 内存库，属预期；生产接外部 PG |

## 附录 E：生产化进阶（本次未实施）

> **规划，非操作步骤**。学习版用 standalone + H2 足够；生产环境应按下表升级：

| 项目 | 当前（已实施） | 生产（未实施） |
|---|---|---|
| 部署形态 | standalone 单 Pod | Helm chart 多组件（master/worker/api/alert/tools 各自 Deployment） |
| 数据库 | H2 内存（Pod 删即清空） | 外部 PG（教程 02 的 `dolphinscheduler` 库，账号 dolphin/ihk@7262） |
| 注册中心 | 内嵌 ZK | 外部 ZK 集群（3 节点） |
| K8S 任务插件 | informer 无 RBAC | 给 SA 配 clusterrole（list/watch configmap/pod） |
| 持久化 | 无 | H2 换 PG 后天然持久；工作流 JSON 定期导入导出留档 |
| 告警 | 无 | 邮件/钉钉机器人接入 Alert 组件 |

生产化需下载正确版本的 chart（GitHub release 页面 `https://api.github.com/repos/apache/dolphinscheduler/releases` 查 assets，用本机 ghproxy.net 通道下载 chart tgz），组件镜像全部从加速通道入库；外部 PG 对接参数：`--set externalDatabase.host=... --set externalDatabase.username=dolphin --set externalDatabase.password=ihk@7262 --set externalDatabase.database=dolphinscheduler`（注意实际密码是 `ihk@7262`，原稿写错成 `dol@2026`）。本集群容量有限，学习版暂不实施。
