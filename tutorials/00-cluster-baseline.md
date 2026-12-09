# 教程00：集群体检与基础环境加固

> 本篇是 13 篇组件教程的**前置作业**。你的集群目前缺少两个底座（StorageClass、metrics-server），不补齐的话，后面 MinIO / Kafka / PostgreSQL / Doris 的 PVC 会一直 Pending，教程里的 YAML 无法跑通。

## 一、你的集群现状（2026-11-13 实测）

| 项目 | 实测结果 | 结论 |
|---|---|---|
| 集群 | `xianchao-k8s`，1 master + 2 worker | 规模够学习，不够跑全套 |
| 版本 | k8s **v1.25.0**，containerd 1.6.33，CentOS 7 | 支持本项目所有组件 |
| 节点规格 | 每节点 **8 vCPU / 3.7 GiB** 可分配内存 / 50 GiB 系统盘 | **内存是唯一瓶颈**，CPU 富余 |
| 节点 IP | master 192.168.40.180，node1 .181，node2 .182 | master 带 `NoSchedule` 污点，业务只上两个 worker |
| 网络 | Calico 3.18.0，Pod CIDR 10.244.0.0/16 | 正常 |
| Ingress | ingress-nginx 已装，**NodePort 30280(http) / 31516(https)** | 所有 Web UI 走这里，不用再开 NodePort |
| 存储 | **StorageClass 0 个、PV 0 个** | ⚠️ **必须先补**，否则所有 PVC Pending |
| 监控 | **无 metrics-server**（`kubectl top` 不可用） | ⚠️ 建议补，用来盯内存 |
| 已装组件 | 仅 Calico、CoreDNS、ingress-nginx、Kuboard；`default` 里有两个 tomcat 测试 Pod | 数据栈从零开始 |
| 资源占用 | 现有运行 Pod 的 requests 合计仅 1.7 核 / 0.32 GiB | 几乎全空，可放心实验 |
| 异常事件 | 无 Warning 事件，3 节点 Ready | 集群健康 |

**一句结论**：这是一个干净、健康、内存偏小的学习集群。整套数据平台（原方案 10 节点 32C/128G）在这上面跑不动，必须走**“分批安装、单组件小规格、学完即卸”**的路线——13 篇教程已按这个前提重写参数。

## 二、工程一：安装 StorageClass（必做，10 分钟）

你的集群没有任何动态存储供给，先装 Rancher **local-path-provisioner**（用宿主机本地盘，最适合单机学习；缺点：Pod 不能漂移，PV 跟着节点走）。

### 2.1 提前拉镜像（国内网络必做）

三个节点都执行：

```bash
# 首选：从自建 Harbor 拉（三节点 containerd 已信任 harbor:443，见方案 C ⑥）
crictl pull harbor:443/hub/rancher/local-path-provisioner:v0.0.24
# helper 镜像已改走 Harbor（见下方 ConfigMap 的 helperPod.yaml），无需单独预拉 busybox
# 兜底：Harbor 不可用时在任意可出网机器
#   docker pull rancher/local-path-provisioner:v0.0.24 && docker save -o lpp.tar rancher/local-path-provisioner:v0.0.24
#   scp lpp.tar root@192.168.40.181:/tmp/ && ctr -n k8s.io images import /tmp/lpp.tar
```

### 2.2 部署

```bash
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.24/deploy/local-path-storage.yaml
# 设为默认 StorageClass，后续 PVC 不用再写 storageClassName
kubectl patch storageclass local-path -p '{"metadata":{"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
```

若 raw.githubusercontent.com 打不开，直接用下面这份等价清单：

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: local-path-storage
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: local-path-provisioner-service-account
  namespace: local-path-storage
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: local-path-provisioner-role
rules:
  - apiGroups: [""]
    resources: ["nodes","persistentvolumeclaims"]
    verbs: ["get","list","watch"]
  - apiGroups: [""]
    resources: ["endpoints","persistentvolumes","pods"]
    verbs: ["*"]
  - apiGroups: ["storage.k8s.io"]
    resources: ["storageclasses"]
    verbs: ["get","list","watch"]
  - apiGroups: [""] 
    resources: ["events"]
    verbs: ["create","patch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: local-path-provisioner-bind
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: local-path-provisioner-role
subjects:
  - kind: ServiceAccount
    name: local-path-provisioner-service-account
    namespace: local-path-storage
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: local-path-provisioner
  namespace: local-path-storage
spec:
  replicas: 1
  selector:
    matchLabels:
      app: local-path-provisioner
  template:
    metadata:
      labels:
        app: local-path-provisioner
    spec:
      serviceAccountName: local-path-provisioner-service-account
      containers:
        - name: local-path-provisioner
          image: rancher/local-path-provisioner:v0.0.24
          imagePullPolicy: IfNotPresent
          command: ["local-path-provisioner","--debug","start",
                    "--config","/etc/config/config.json"]
          volumeMounts:
            - name: config-volume
              mountPath: /etc/config/
          env:
            - name: POD_NAMESPACE
              valueFrom:
                fieldRef:
                  fieldPath: metadata.namespace
          resources:
            requests: {cpu: 20m, memory: 32Mi}
            limits: {cpu: 200m, memory: 128Mi}
      volumes:
        - name: config-volume
          configMap:
            name: local-path-config
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: local-path-config
  namespace: local-path-storage
data:
  config.json: |-
    {
      "nodePathMap": [
        {"node": "DEFAULT_PATH_FOR_NON_LISTED_NODES", "paths": ["/opt/local-path-provisioner"]}
      ]
    }
  setup: |-
    #!/bin/sh
    set -eu
    mkdir -m 0777 -p "$VOL_DIR"
  teardown: |-
    #!/bin/sh
    set -eu
    rm -rf "$VOL_DIR"
  helperPod.yaml: |-
    apiVersion: v1
    kind: Pod
    metadata:
      name: helper-pod
    spec:
      priorityClassName: system-node-critical
      tolerations:
        - key: node.kubernetes.io/disk-pressure
          operator: Exists
          effect: NoSchedule
      containers:
        - name: helper-pod
          image: harbor:443/hub/library/busybox:1.36
          imagePullPolicy: IfNotPresent
---
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: local-path
  annotations:
    storageclass.kubernetes.io/is-default-class: "true"
provisioner: rancher.io/local-path
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
```

### 2.3 验收

```bash
kubectl get sc                      # 期望 local-path (default)
kubectl get pods -n local-path-storage   # 1/1 Running
# 冒烟测试
kubectl create ns smoke
cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: PersistentVolumeClaim
metadata: {name: t, namespace: smoke}
spec: {accessModes: [ReadWriteOnce], resources: {requests: {storage: 1Gi}}}
EOF

# 关键一步：PVC 必须等一个 Pod 来"消费"它才会绑定（WaitForFirstConsumer）
# 所以此时 kubectl get pvc 看到 Pending 是正常的，不是故障！
cat <<'EOF' | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata: {name: pvc-smoke, namespace: smoke}
spec:
  containers:
  - name: main
    image: harbor:443/hub/library/busybox:1.36
    command: ["sh", "-c", "echo smoke-ok > /data/hello.txt && sleep 600"]
    volumeMounts: [{name: data, mountPath: /data}]
  volumes:
  - name: data
    persistentVolumeClaim: {claimName: t}
EOF

# 验收三连（等 30 秒）
kubectl get pvc -n smoke        # 现在才是 Bound
kubectl logs -n smoke pvc-smoke # 没报错即可（文件写入在容器内）
kubectl get pod -n smoke pvc-smoke -o jsonpath='{.spec.nodeName}'; echo   # PV 落在哪台节点

# 测完清场（删 ns 会连 PVC/Pod/PV 一起删掉）
kubectl delete ns smoke
```

**三条使用约束**（后面所有教程都受它影响）：
1. PV 绑定在 Pod 首次调度到的节点上，**Pod 重启后可能调度到别的节点导致挂载失败**——给有状态组件加 `nodeSelector` 固定节点；
2. 数据在 `/opt/local-path-provisioner/` 下，删 PVC 即删数据（reclaimPolicy=Delete），实验数据别当生产；
3. 磁盘只有 50 GiB/节点，**所有 PVC 请控制在 10 GiB 以内**。

## 三、工程二：安装 metrics-server（建议做，5 分钟）

没有它 `kubectl top` 全报错，也没法用一条命令看节点内存余量——扩容后你有 3 台节点、约 19 GiB 总内存，日常巡检的第一条命令就是 `kubectl top nodes`。

**离线清单已备好**：`offline/metrics-server/components-cn.yaml`（基于官方 v0.6.4，已改好三处：镜像换阿里云 `google_containers`、加了 `--kubelet-insecure-tls`、资源 requests/limits 调低到 50m/100Mi）。传上去一次 apply 即可，不用下载源文件再打两次补丁：

```powershell
# Windows 上传输（PowerShell / Git Bash）
scp "D:\K8S学习\output\20261111-dataphin-k8s-v2\offline\metrics-server\components-cn.yaml" root@192.168.40.180:/root/
```

```bash
# master 上执行
kubectl apply -f /root/components-cn.yaml
```

> 如果你不想传文件，也可以走原版路径（下载 → patch → set image 三步）：`kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.6.3/components.yaml`，然后 `kubectl patch deployment metrics-server -n kube-system --type=json -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]'`，最后 `kubectl set image deployment/metrics-server -n kube-system metrics-server=registry.cn-hangzhou.aliyuncs.com/google_containers/metrics-server:v0.6.3`。效果相同，只是多两步。

两个必懂的参数：

- `--kubelet-insecure-tls`：kubeadm 集群的 kubelet 用自签证书，metrics-server 默认会校验 CA，校验不过就永远 NotReady。学习环境直接跳过校验；生产环境应改为给节点签发受信证书；
- 版本选 v0.6.x：k8s 1.25 配 v0.6.3/v0.6.4 兼容性最好，v0.7+ 对老版本要求更高。

验收（等 60 秒）：

```bash
kubectl top nodes     # 能出 CPU/MEM 两列数字即成功；预期 3 台，worker 内存明显大于 master
kubectl top pods -A | head
kubectl get apiservice v1beta1.metrics.k8s.io   # AVAILABLE 应为 True
```

排障：`kubectl top` 报 `error: Metrics API not available` → 看 APIService；报 `nodes ... connection refused` 或卡住 → `kubectl describe pod -n kube-system -l k8s-app=metrics-server`，多半是镜像没换成国内源。

**附：local-path 供给失败的排障套路（2026-11-17 实战踩坑）**

冒烟 PVC 一直 Pending、Pod 一直 Pending 且 Events 全空时的排查链路：

```bash
kubectl logs -n local-path-storage deploy/local-path-provisioner --tail=20
```

看到 `ProvisioningFailed ... create process timeout after 120 seconds` 就往下查 helper Pod：

```bash
kubectl get pods -n local-path-storage | grep helper
kubectl describe pod -n local-path-storage helper-pod-create-pvc-xxxx | tail -10
```

若 helper Pod 报 `ErrImagePull`（默认镜像 `docker.io/library/busybox:latest` 国内拉不到），修法是改 ConfigMap 里的 helperPod.yaml 为国内全路径（`harbor:443/hub/library/busybox:1.36`）再删掉 provisioner Pod 让它重启。两个关键认知：

1. **PVC 的事件是骗人的**：PVC `t` 的 Events 可能为空，真实失败信息只在 provisioner 的日志里（它以事件形式挂在 PVC 上，但 describe pvc 不一定显示）；
2. **存储类的问题要看"供给链"而不是调度**：Pod Pending + 无事件时，先确认 provisioner 活着、再看它日志，最后看 helper Pod——这条链路里任何一环断了，表象都是"全部 Pending、没有报错"。


## 四、工程三：镜像准备（决定后面 13 篇能否跑起来）

你的集群核心组件用的是 `registry.cn-hangzhou.aliyuncs.com` 镜像，说明 docker.io 大概率不通。三个方案，按条件选：

**方案 A（推荐）：给 containerd 配镜像加速器**，三个节点都要改：

```bash
cat >> /etc/containerd/config.toml <<'EOF'

[plugins."io.containerd.grpc.v1.cri".registry.mirrors."docker.io"]
  endpoint = ["https://docker.m.daocloud.io", "https://hub-mirror.c.163.com"]

[plugins."io.containerd.grpc.v1.cri".registry.mirrors."quay.io"]
  endpoint = ["https://quay.m.daocloud.io"]

[plugins."io.containerd.grpc.v1.cri".registry.mirrors."ghcr.io"]
  endpoint = ["https://ghcr.m.daocloud.io"]

[plugins."io.containerd.grpc.v1.cri".registry.mirrors."registry.k8s.io"]
  endpoint = ["https://k8s.m.daocloud.io"]
EOF
systemctl restart containerd && systemctl status containerd --no-pager | head -5
```

**方案 B：中转机导入**（工厂/内网环境最稳）

```bash
# 在能出网的机器（走 Harbor 则一次 push，三节点共享，最省事）
docker pull minio/minio:RELEASE.2024-06-13T22-53-53Z
docker tag  minio/minio:RELEASE.2024-06-13T22-53-53Z harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z
docker push harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z
# 或在目标节点直接从 Harbor 拉
#   crictl pull harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z
```

**方案 C（已有 Harbor 就走这条，最彻底）：全部镜像先进 Harbor，集群只认内网**

思路是把"能出网的机器"和"跑容器的集群"彻底解耦：中转机负责从公网拉、打标签、推 Harbor；集群只从 Harbor 拉，永远不再碰 docker.io。

**① Harbor 的项目结构**——按源 registry 分 project，路径可逆、跨源同名仓库不撞车：

```text
harbor/
├── hub/     ← docker.io            例 hub/minio/minio:RELEASE.2024-06-13T22-53-53Z
├── quay/    ← quay.io              例 quay/strimzi/kafka:0.44.0-kafka-3.8.0
├── ghcr/    ← ghcr.io              例 ghcr/apache/flink-kubernetes-operator:1.9.0
├── k8sio/   ← registry.k8s.io      例 k8sio/kube-state-metrics/kube-state-metrics:v2.9.2
└── aliyun/  ← registry.cn-hangzhou.aliyuncs.com  例 aliyun/google_containers/metrics-server:v0.6.4
```

不要用单一 project 平铺：`docker.io/prometheus/node-exporter` 和 `quay.io/prometheus/node-exporter` 是两个不同镜像，平铺会互相覆盖。

**② 清单与同步脚本已备好**（2026-11-17 逐篇核对 + 全量实测）：

```text
offline/harbor/images.txt          # 34 个镜像，按 core/storage/pipeline/compute/query/govern/monitor 分 7 批
                                   # 注意：这里的 compute/query/govern 只是镜像分组名，与命名空间无关，命名空间见 5.1
offline/harbor/sync-to-harbor.sh   # pull -> tag -> push，多通道自动降级 + 超时保护
offline/harbor/README.md           # Harbor 建项、通道矩阵、containerd 信任、各 Chart values 覆盖、验收
```

**③ 中转机上有两条硬性前提**（都实测踩过，不满足必定失败）：

1. **Harbor 地址必须带端口**。Docker 解析镜像名时第一段必须含 `.` 或 `:`，否则 `harbor/hub/x` 会被当成 Docker Hub 命名空间（即 `docker.io/harbor/hub/x`），push 报 `request canceled while waiting for connection`。统一写 `harbor:443`。
2. **信任 Harbor 的私有 CA**（Harbor 的证书是 `/data/ssl/ca.pem` 签发的，仅 CN 无 SAN）：

```bash
mkdir -p /etc/docker/certs.d/harbor:443
cp /data/ssl/ca.pem /etc/docker/certs.d/harbor:443/ca.crt
docker login harbor:443 -u admin -p '你的密码'      # 应输出 Login Succeeded
```

```bash
cd offline/harbor
export HARBOR=harbor:443 HARBOR_USER=admin HARBOR_PASS='你的密码'
./sync-to-harbor.sh --dry-run      # 先看每条镜像的候选通道
./sync-to-harbor.sh                # 全量；也可按批：core storage pipeline ...
```

**④ 本环境必须走镜像加速通道，直连 docker.io 无解**。实测结论：`registry-1.docker.io` 的 A 记录被解析到 `59.24.3.173`（韩国 KT）、AAAA 到 `2a03:2880:…:face:b00c`（Facebook 段），连查阿里 DoH 都返回被劫持的 `199.59.148.201`（Twitter 段）——**改 hosts 拿不到可信 IP**。脚本内置降级顺序，实测可用组合：

| 通道 | 覆盖范围 | 实测 |
|---|---|---|
| `swr.cn-north-4.myhuaweicloud.com/ddn-k8s` | docker.io + registry.k8s.io，前缀式 | ✅ 主力，速度快；有仓库白名单，白名单外报 `denied: You may not login yet` |
| `docker.m.daocloud.io` | docker.io 的 `library/*` 与热门仓库 | ✅ 可用；`minio/*`、`apache/dolphinscheduler` 被拒 |
| `ghcr.nju.edu.cn` | ghcr.io | ✅ 可用（直连 ghcr 能握手但层下载极慢） |
| `quay.nju.edu.cn` | quay.io | ⚠️ manifest 200 但层永远 `Waiting`，**实际拉不动** |

**⑤ 实测入库结果：24 个仓库，3 项缺口**

| 源仓库 | project | 应入 | 实际 |
|---|---|---|---|
| docker.io | `hub` | 19 | **19** ✅ |
| quay.io | `quay` | 2 | **2** ✅（strimzi operator + kafka） |
| ghcr.io | `ghcr` | 2 | **2** ✅（flink-operator + spark-operator） |
| registry.cn-hangzhou.aliyuncs.com | `aliyun` | 1 | **1** ✅ |
| registry.k8s.io | `k8sio` | 1 | 0（随监控批次关闭） |

三项缺口及处置（详见 README 第 5 节 R5/R6）：

| 镜像 | 原因 | 处置 |
|---|---|---|
| `selectdb/doris.be-ubuntu:2.1.6` | 1.9G，最大层在四条通道都停在 `Pulling fs layer` | 换 2.0.x 小版本，或离线 `docker save/load` 搬运 |
| `apache/dolphinscheduler:3.2.1` | **3.2.x 全 tag 已从 Hub 清理**，仅 latest（1.5G）且拉不完 | 用 latest 并回填真实版本，或从节点导出 |
| 监控栈 8 个 | quay 的 blob 走 `cdn01.quay.io`/S3，本网络不可达（R6） | 集群已装好，整组跳过 |

**⑥ 集群侧 containerd 信任 Harbor —— ✅ 已于 2026-11-17 在三个节点（master1/node1/node2）执行完毕并验收通过**。以下为实际落地的配置，新节点加入时照抄：

```bash
# 1. 域名解析（三节点实测已有该条目）
grep -q '192.168.40.132 harbor' /etc/hosts || echo '192.168.40.132 harbor' >> /etc/hosts

# 2. 装 CA（从 Harbor 宿主机取 /data/ssl/ca.pem）
mkdir -p "/etc/containerd/certs.d/harbor:443" /etc/containerd/certs.d/harbor
cp /tmp/harbor-ca.pem "/etc/containerd/certs.d/harbor:443/ca.crt"
cp /tmp/harbor-ca.pem  /etc/containerd/certs.d/harbor/ca.crt

# 3. hosts.toml（两个目录内容相同；本集群是 1.6 新版 certs.d 布局，不改 config.toml）
cat > "/etc/containerd/certs.d/harbor:443/hosts.toml" <<'EOF'
server = "https://harbor:443"

[host."https://harbor:443"]
  capabilities = ["pull", "resolve", "push"]
  skip_verify = true
EOF
cp "/etc/containerd/certs.d/harbor:443/hosts.toml" /etc/containerd/certs.d/harbor/hosts.toml

# 4. 重启并验收
systemctl restart containerd && systemctl is-active containerd kubelet
crictl rmi harbor:443/hub/library/nginx:alpine 2>/dev/null
crictl pull harbor:443/hub/library/nginx:alpine   # 实测 3.2s / 26.4MB，三节点全过
```

> 实测要点：
> - project 均为 public，**匿名拉取即可**，不需要 auth 和 imagePullSecret；
> - `skip_verify = true` 必填（证书只有 CN、无 SAN），CA 文件也一并装上，两道保险；
> - containerd 重启对存量容器无影响（验证时 26 Pod Running 全部无感）。

**⑦ Helm 安装时一行切换**：`--set image.registry=harbor:443`，project 名放进 repository：

```bash
helm install trino trino/trino -n trino \
  --set image.registry=harbor:443 --set image.repository=hub/trinodb/trino ...
```

有两个例外要记牢（教程 14 已踩过同一个坑）：
- **grafana 子 chart 没有 `image.registry` 字段**，必须整条写 `repository: harbor:443/hub/grafana/grafana`；
- **kube-prometheus-stack 的 config-reloader 不在 `helm template` 输出里**，它通过 operator 的 `--prometheus-config-reloader=` 参数注入，所以模板只渲染出 7 个镜像、实际要 8 个。

**⑧ 原清单的 21 行已作废**，其中有 9 处版本或名称与实际教程不符，按旧清单执行会在安装阶段报 `manifest unknown`：

| 组件 | 旧清单 | 现在正确值 |
|---|---|---|
| metrics-server | v0.6.3 | v0.6.4 |
| strimzi-operator / kafka | 0.38.0 / kafka 3.6.0 | **0.44.0 / kafka 3.8.0** |
| seatunnel | 2.3.5 | **2.3.8** |
| flink / flink-operator | 1.18.1-scala / 1.8.0 | **1.18 / 1.9.0** |
| spark-operator | 2.0.2 | **2.6.0** |
| kyuubi | 1.9.0 | **1.9.2** |
| doris | apache/doris:fe-2.1.3 | **selectdb/doris.fe-ubuntu:2.1.6** |
| apisix-dashboard | 3.0.1-alpine | 教程 13 未使用，已删 |

另外补上了旧清单完全漏掉的 5 类：helper 用的 `busybox:1.36`（PVC Pending 的元凶就是它）、`minio/mc`、教程 14 整套 8 个监控镜像、`mysql:8.0`/`nginx:alpine` 两个验证客户端、DolphinScheduler 的 zookeeper 子 chart。

> 六个必须提前知道的风险（详见 `offline/harbor/README.md` 第 5 节，R1/R5/R6 已实测确认）：
> **R1** bitnami 仓库已收紧：实测 `bitnami/postgresql:15.6.0`、`bitnami/etcd:3.5.12` **均不存在**，只有 `latest`（PG 为 **17.2**，跨两个大版本）；`bitnami/zookeeper:3.8.1` 仍可拉。装教程 02 时记得把 tag 改 latest 或补固定 tag。
> **R2** 教程 03 的 `install/latest`、教程 10 的 `master` 分支没有版本锚点，离线化前必须固定版本；
> **R3** trino/apisix/spark-operator/dolphinscheduler 的镜像 tag 由 Chart 版本决定，装前用 `helm template ... | grep image:` 反填清单；
> **R4** Harbor v2.3.0 对 OCI index 支持不完整，三节点都是 amd64，优先走单架构 `docker push`；
> **R5** 大镜像（>1G）若反复卡在**同一层号**不动，说明该层镜像站未缓存且回源被阻断，换通道无用，应换小版本或离线搬运；层号一直在变则属"慢但可行"，分次重跑可完成；
> **R6** quay.io 的 API 通但 blob（`cdn01.quay.io`/S3）不可达，监控栈 6 个镜像拉不进来，需从节点 containerd `ctr images export` 导出后 `docker load` 再 push。

## 五、命名空间与访问约定（后续教程全部遵循）

### 5.1 一个组件一个命名空间

规则：**命名空间名 = 组件名**。集群里已经有两个按这个规则在跑的：`minio`（教程 01）、`monitoring`（教程 14），后面全部沿用。

这么定的三个理由：

- 删组件一条命令清干净：`kubectl delete ns doris`
- 每个 ns 单独设配额，一个组件失控不会拖垮别人
- `kubectl get pods -n trino` 只看这一个组件，排查时不用在几十个 Pod 里翻

```bash
# 一次全建好（幂等：已存在的不会报错）
for ns in minio postgresql iceberg kafka seatunnel flink spark trino kyuubi \
          doris dolphinscheduler datahub apisix monitoring; do
  kubectl create ns $ns --dry-run=client -o yaml | kubectl apply -f -
done
```

| 命名空间 | 放什么 | 对应教程 | 现状 |
|---|---|---|---|
| `minio` | MinIO 对象存储 | 01 | ✅ 已建已跑 |
| `postgresql` | PostgreSQL（Iceberg Catalog 元库） | 02 | 待建 |
| `kafka` | Kafka（Strimzi） | 03 | 待建 |
| `iceberg` | Iceberg REST Catalog | 04 | 待建 |
| `seatunnel` | SeaTunnel 集成作业 | 05 | 待建 |
| `flink` | Flink Operator + CDC 作业 | 06 | 待建 |
| `spark` | Spark / Spark Operator | 07 | 待建 |
| `trino` | Trino | 08 | 待建 |
| `kyuubi` | Kyuubi | 09 | 待建 |
| `doris` | Doris | 10 | 待建 |
| `dolphinscheduler` | DolphinScheduler | 11 | 待建 |
| `datahub` | DataHub | 12 | 待建 |
| `apisix` | APISIX | 13 | 待建 |
| `monitoring` | kube-prometheus-stack | 14 | ✅ 已建已跑 |

**跨命名空间访问必须写全称**：

```
pg-postgresql.postgresql.svc.cluster.local:5432     ✅ 任何 ns 里都能解析
pg-postgresql.postgresql.svc:5432                   ⚠️ 只在部分场景可用，别依赖
pg-postgresql:5432                                  ❌ 只在 postgresql ns 内部有效
```

这一点是后续教程最容易踩的坑：SPARK/Flink 作业跑在 `spark`/`flink` ns，连 PG 和 MinIO 都必须写全称。

### 5.2 资源配额（防止某个组件吃光节点把机器拖死）

```yaml
apiVersion: v1
kind: ResourceQuota
metadata: {name: quota, namespace: postgresql}   # 每个业务 ns 改这一行，各 apply 一次
spec:
  hard:
    requests.cpu: "4"
    requests.memory: 4Gi
    limits.memory: 8Gi
    persistentvolumeclaims: "6"
    requests.storage: 40Gi
```

两个 worker 各 **9.58 GiB** 可分配（master 3.58 GiB，不跑业务），单 ns 限 4Gi requests 足够任何单个学习组件。**配额 + LimitRange 是这个小集群的安全带**。

### 5.3 Web 访问统一走 Ingress（NodePort 30280）

```bash
# 在你自己电脑的 hosts 文件里加（Windows: C:\Windows\System32\drivers\etc\hosts）
# 192.168.40.180 是 master，ingress-nginx 的 NodePort 在三个节点上都监听，写哪个都通
192.168.40.180  minio.k8s.local trino.k8s.local doris.k8s.local ds.k8s.local \
                flink.k8s.local apisix.k8s.local datahub.k8s.local
```

端口统一 **30280**（ingress-nginx 的 NodePort，集群里已装）。

| 组件 | 访问地址 | Service / 端口 | 命名空间 |
|---|---|---|---|
| MinIO Console | http://minio.k8s.local:30280 | `minio` / 9001 | `minio` |
| Trino UI | http://trino.k8s.local:30280 | `trino` / 8080 | `trino` |
| Flink UI | http://flink.k8s.local:30280 | `flink-rest` / 8081 | `flink` |
| Doris FE | http://doris.k8s.local:30280 | `doris-fe` / 8030 | `doris` |
| DolphinScheduler | http://ds.k8s.local:30280 | `ds-api` / 12345 | `dolphinscheduler` |
| APISIX Dashboard | http://apisix.k8s.local:30280 | `apisix-dashboard` / 9000 | `apisix` |
| Spark UI | `kubectl -n spark port-forward` | 4040 | `spark` |

> MinIO 目前还有一条**已实测**的直连路径：`http://<节点IP>:30901`（NodePort，教程 01 用的就是它）。Ingress 与 NodePort 指向同一个 Service，两种都能用，不冲突。

Ingress 写法示例（后面各教程直接套，只改 name/namespace/host/service）：

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: minio-console
  namespace: minio
spec:
  ingressClassName: nginx
  rules:
    - host: minio.k8s.local
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: minio
                port:
                  number: 9001
```

验证 Ingress 是否生效：

```bash
kubectl get ingress -A                 # 看 ADDRESS 列有值
curl -I -H "Host: minio.k8s.local" http://192.168.40.180:30280/
```

## 六、内存预算：为什么必须分批装

| 批次 | 组件 | 内存 limits 合计 | 建议 |
|---|---|---|---|
| A 常驻底座 | local-path + metrics-server + MinIO + PostgreSQL | ≈ 1.3 GiB | 一直开着 |
| B 数据链路 | Kafka + Iceberg REST + SeaTunnel 作业 | ≈ 2.3 GiB | 学习时开，学完 `kubectl scale` 归零 |
| C 计算引擎 | Spark **或** Flink（二选一） | ≈ 1.6~2.0 GiB | 一次只跑一个 |
| D 查询服务 | Trino **或** Kyuubi **或** Doris | 1.5~3.0 GiB | Doris 会吃掉整台 node2，装它时先停 B/C |
| E 调度治理 | DolphinScheduler + APISIX | ≈ 2.1 GiB | 与 D 错峰 |

**硬约束**：两个 worker 各 **9.58 GiB** 可分配，合计 19.16 GiB（master 3.58 GiB 不跑业务）。A+B+C 同时在跑约 5.2 GiB，余量充足；上 Doris 那 3 GiB 也不再需要先把 Kafka、Flink 停掉。

**一条实用命令**（随时看还剩多少）：

```bash
kubectl top nodes
kubectl get pods -A --field-selector=status.phase=Running -o json \
 | python3 -c "import json,sys;d=json.load(sys.stdin);print(sum(1 for _ in d['items']),'running pods')"
# 建议给所有实验组件加统一标签，方便一键归零：
# for ns in kafka flink spark trino doris; do kubectl scale deploy -n $ns -l lab=true --replicas=0; done
```

## 七、本篇验收清单

- [ ] `kubectl get sc` 显示 `local-path (default)`
- [ ] `kubectl get pods -n local-path-storage` 为 Running
- [ ] PVC 冒烟测试状态为 `Bound`
- [ ] `kubectl top nodes` 能输出数字
- [ ] 14 个组件命名空间已建（`kubectl get ns` 能看到 `minio`、`postgresql`、`trino` 等），`postgresql` 有 ResourceQuota
- [ ] 镜像通道打通：`crictl pull` 能拉到 minio 镜像（走 Harbor 则 `harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z`）
- [ ] hosts 里已加入 `minio.k8s.local` 等域名

七项全过，再进教程 01。

## 八、官方文档与排障入口

- local-path-provisioner：https://github.com/rancher/local-path-provisioner（README 的 Configuration 一节说明默认路径与 nodePathMap）
- metrics-server：https://github.com/kubernetes-sigs/metrics-server（FAQ 里 `--kubelet-insecure-tls` 与 403 问题）
- containerd 镜像配置：https://github.com/containerd/containerd/blob/main/docs/cri/config.md（`registry.mirrors` 与 `config_path` 两种写法）
- 排障兜底：
  - PVC 一直 Pending → `kubectl describe pvc <name>` 看 Events，90% 是"no storage class"或"no matching node"
  - Pod 卡 ContainerCreating → `kubectl describe pod` 看是否镜像拉取失败
  - `kubectl top` 报 `Metrics API not available` → metrics-server Pod 是否 Ready、是否加了 insecure-tls
