# 教程14：Prometheus 监控与 Grafana 可视化

> 上位文档：《学习路线总纲》 https://xcn7mm8spku0.feishu.cn/docx/MnuCdfQzQoemXzxBPttcfcEOngf
> 位置说明：本篇建议在**教程 00 完成后、教程 01 之前**学习——先把"眼睛"装上，后面每个组件的内存水位、Pod 状态变化都能亲眼看到，学习效率会高一截。
>
> ⚠️ **本集群已经装好（kube-prometheus-stack 48.3.3，8 Pod Running / 22 targets up）**。若你只是复习或验证，**不要重复 `helm install`**，直接跳到第四节做查询练习即可。`helm -n monitoring list` 能看到 `kps` 即为已装。

## 一、这是什么？解决什么问题？

Prometheus 是 K8S 生态的**事实标准监控系统**：它定时"拉取"（pull）各组件暴露的 `/metrics` HTTP 端点，把指标存进自己的时序数据库，再用 PromQL 查询、按规则告警。Grafana 则是它的"仪表盘"——把 Prometheus 里的数字画成图表。

解决什么问题？没有监控时：

- 一个 Pod 为什么重启了？内存是不是先涨到顶再 OOMKilled 的？——没数据，只能猜；
- 我们扩容到 9.58 GiB 后，到底还剩多少可分配内存？——之前只能用 `kubectl describe node` 看静态值；
- Kafka 消费积压、Flink 反压、Doris 查询变慢，都需要"随时间变化的曲线"来定位。

一句话：**metrics-server 告诉你"现在"（kubectl top），Prometheus 告诉你"历史和趋势"，Grafana 让趋势一眼可见。** 三者互补，不重复。

> 你工作区里的《Prometheus+k8s+grafana构建监控告警系统.docx》讲的是手工 YAML 部署版本，本教程用 **kube-prometheus-stack（Helm 一键全家桶）**，这是当前生产主流方式，两者指标概念完全通用。

## 二、四个核心概念

### 1. 指标模型（Metric）

每个指标就是一个带时间戳的数值序列，四大类型：

- **Counter**：只增不减的计数器（如 HTTP 请求总数）；
- **Gauge**：可增可减的瞬时值（如内存使用量、Pod 数）；
- **Histogram / Summary**：分布统计（如请求耗时分桶）。

每条指标带 label（标签），例如 `container_memory_usage_bytes{namespace="kafka", pod="kafka-0"}`——PromQL 的强大之处就在于按 label 切片聚合。

### 2. Prometheus Operator 与 ServiceMonitor

这是 kube-prometheus-stack 的灵魂，也是你 Operator 概念的第二个实战案例：

- **Prometheus** CR：声明一个 Prometheus 实例（存多久、抓取哪些目标、多少副本）；
- **ServiceMonitor** CR：声明"抓哪些 Service"——不用手工维护 targets 列表，Operator 自动发现并生成抓取配置；
- **PrometheusRule** CR：告警规则也是声明式的 YAML。

### 3. Exporter（指标暴露者）

Prometheus 自己不主动采集，靠"被监控对象暴露指标"：

- **node-exporter**：每个节点一个 DaemonSet，暴露 CPU/内存/磁盘/网络；
- **kube-state-metrics**：把 API Server 里 Pod/Deployment/Job 等对象状态转成指标；
- 组件自带 exporter：Kafka（kafka-exporter）、MySQL（mysqld-exporter）、Redis、IPMI……后面积累的组件大多有现成 exporter。

### 4. Alertmanager（告警路由）

Prometheus 按 `PrometheusRule` 算出告警 → 推给 Alertmanager → 它负责**去重、分组、静默、路由**（发到邮件/钉钉/企微 webhook）。学习阶段可先不配接收器，跑通"告警触发 → Alertmanager 页面可见"即可。

## 三、K8S 最简搭建（kube-prometheus-stack）

### 3.1 加 Helm 仓库并安装

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

# 先做一次 dry-run 看渲染结果
helm install kps prometheus-community/kube-prometheus-stack \
  -n monitoring --create-namespace \
  --dry-run > kps-dryrun.yaml

# 正式安装（学习环境 values 见 3.2）。用 upgrade --install：失败后可直接重跑修好
helm upgrade --install kps prometheus-community/kube-prometheus-stack \
  -n monitoring --create-namespace \
  --version 48.3.3 \
  -f values-learning-cn.yaml --timeout 12m

# 国内拉不到仓库时，改用离线 chart（同目录 kube-prometheus-stack-48.3.3.tgz）
helm upgrade --install kps ./kube-prometheus-stack-48.3.3.tgz \
  -n monitoring --create-namespace \
  -f values-learning-cn.yaml --timeout 12m
```

### 3.2 学习环境 values（已按 19.16 GiB 集群调小，可直接用）

```yaml
# values-learning-cn.yaml —— xianchao-k8s 学习版（国内网络可直用）
fullnameOverride: kps

# 【必须知道】不要设 global.imageRegistry！
# kube-state-metrics / node-exporter 的镜像是 {{ global.imageRegistry }}/{{ image.repository }} 拼出来的，
# global 有值就会覆盖子 chart 自己的 image.registry，kube-state-metrics 会被拼成
# quay.m.daocloud.io/google_containers/kube-state-metrics（该路径不存在，403），从而 ImagePullBackOff。
# 结论：每个组件显式写 registry。

# —— Prometheus Operator ——
prometheusOperator:
  image:
    registry: quay.m.daocloud.io
    repository: prometheus-operator/prometheus-operator
    tag: v0.66.0
  prometheusConfigReloader:
    image:
      registry: quay.m.daocloud.io
      repository: prometheus-operator/prometheus-config-reloader
      tag: v0.66.0
  admissionWebhooks:
    enabled: false            # 必须关：证书 Job 镜像 registry.k8s.io/ingress-nginx/kube-webhook-certgen 国内拉不到，会卡 pre-install 直到超时
    patch:
      enabled: false
  tls:
    enabled: false            # 必须与上面一起关：否则 operator 挂载不存在的 Secret kps-admission，永远 ContainerCreating
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits:   {cpu: 300m, memory: 256Mi}

# —— Prometheus 本体：单副本、保留 3 天、内存限制 1.5Gi ——
prometheus:
  prometheusSpec:
    replicas: 1
    retention: 3d
    retentionSize: 3GB
    image:
      registry: quay.m.daocloud.io
      repository: prometheus/prometheus
      tag: v2.45.0
    resources:
      requests: {cpu: 300m, memory: 768Mi}
      limits:   {cpu: 1,    memory: 1536Mi}
    thanos: {}
    serviceMonitorSelectorNilUsesHelmValues: false
    podMonitorSelectorNilUsesHelmValues: false

# —— Grafana：注意它没有 image.registry 字段，镜像路径要整体写进 repository ——
grafana:
  adminPassword: "prom-operator"
  image:
    repository: docker.m.daocloud.io/grafana/grafana
    tag: 10.0.3
  sidecar:
    image:
      repository: quay.m.daocloud.io/kiwigrid/k8s-sidecar
      tag: 1.24.6
  resources:
    requests: {cpu: 100m, memory: 128Mi}
    limits:   {cpu: 500m, memory: 300Mi}
  persistence:
    enabled: false
  testFramework: {enabled: false}

# —— Alertmanager：单副本限 128Mi ——
alertmanager:
  alertmanagerSpec:
    replicas: 1
    image:
      registry: quay.m.daocloud.io
      repository: prometheus/alertmanager
      tag: v0.25.0
    resources:
      requests: {cpu: 50m, memory: 64Mi}
      limits:   {cpu: 200m, memory: 128Mi}

# —— 采集代理 ——
# kube-state-metrics 官方镜像在 registry.k8s.io（国内不可达），华为镜像站按原路径镜像
kube-state-metrics:
  image:
    registry: swr.cn-north-4.myhuaweicloud.com/ddn-k8s/registry.k8s.io
    repository: kube-state-metrics/kube-state-metrics
    tag: v2.9.2
  resources:
    limits: {cpu: 200m, memory: 128Mi}

prometheus-node-exporter:
  image:
    registry: quay.m.daocloud.io
    repository: prometheus/node-exporter
    tag: v1.6.0
  resources:
    limits: {cpu: 200m, memory: 64Mi}

# —— 关掉抓不到的控制面组件（避免 dead target）——
defaultRules:
  create: true          # 保留默认告警规则，能直观看到告警效果
kubeControllerManager:
  enabled: false        # master 上没有对应端口暴露，关掉避免死 target
kubeScheduler:
  enabled: false
kubeEtcd:
  enabled: false        # etcd 指标需要证书，学习环境抓不到
kubeProxy:
  enabled: false
```

> **镜像路径自检（不用真拉，30 秒验完）**：`curl` 打 registry 的 manifest 接口，返回 200 说明路径存在、401 说明要 token、403/404 说明该镜像站没有这个仓库。教训：`registry.cn-hangzhou.aliyuncs.com/google_containers` 里**没有** kube-state-metrics（404），而 `swr.cn-north-4.myhuaweicloud.com/ddn-k8s/registry.k8s.io` 有（200）。

> 合计内存占用约 **2.3 GiB**（Prometheus 1.5 + Grafana 0.3 + Alertmanager/Operator/kube-state-metrics 等余量）。按总纲内存分组，这属于 **A 组常驻底座**的一部分；与 Kafka+SeaTunnel 同开约 13 GiB，仍在安全水位内。

### 3.3 验证安装

```bash
# 1. 全部 Pod Running（实测 8 个）
kubectl get pods -n monitoring -o wide
# 实测清单（注意 operator 派生的名字是 <kind>-<CR名>，没有 kps- 前缀）：
#   alertmanager-kps-alertmanager-0     2/2 Running   ← CR 派生，2 个容器 = alertmanager + config-reloader
#   prometheus-kps-prometheus-0         2/2 Running   ← CR 派生，2 个容器 = prometheus + config-reloader
#   kps-grafana-xxxxx                   3/3 Running   ← 1 主容器 + 2 个 k8s-sidecar
#   kps-kube-state-metrics-xxxxx        1/1 Running
#   kps-operator-xxxxx                  1/1 Running
#   kps-prometheus-node-exporter-xxxxx  1/1 Running ×3（每节点一个）

# 2. Operator 生成的两个 CR 必须是 RECONCILED=True / AVAILABLE=True
kubectl get prometheus,alertmanager -n monitoring
# 预期：kps-prometheus / kps-alertmanager 各 1/1，RECONCILED=True
kubectl get servicemonitor,prometheusrule -n monitoring | head

# 3. Prometheus UI（Service 名 = CR 名 kps-prometheus，不是 chart 全名）
kubectl port-forward -n monitoring svc/kps-prometheus 9090:9090
# 浏览器开 http://localhost:9090，在查询框输入：
  up                                          # 所有抓取目标应为 1
  container_memory_usage_bytes{pod=~"kafka.*"} # 装了 Kafka 后可查
  sum by (node) (rate(node_cpu_seconds_total{mode!="idle"}[5m]))

# 4. Grafana 验证
kubectl port-forward -n monitoring svc/kps-grafana 3300:80
# http://localhost:3300  admin/prom-operator
# Dashboards → 浏览自带仪表盘：Node Exporter / Kubernetes / Compute Resources 等
```

> port-forward 只是临时验证方式。学习阶段建议直接把两个服务改成 NodePort 暴露（见 3.4），配合 ingress-nginx 的 30280 也可以走 Ingress。

### 3.4 常驻访问（NodePort 方式）

不要新建 Service 去打标签选择器——operator 给 Prometheus Pod 打的是 `operator.prometheus.io/name: <CR名>`，手写 selector 很容易写错。**直接改现有 Service 的类型**最稳：

```bash
# 方式一：让 K8s 自动分配 nodePort（30000-32767 随机）
kubectl -n monitoring patch svc kps-prometheus -p '{"spec":{"type":"NodePort"}}'
kubectl -n monitoring patch svc kps-grafana    -p '{"spec":{"type":"NodePort"}}'
kubectl -n monitoring get svc kps-prometheus kps-grafana    # 看自动分配的 PORT(S)

# 方式二：指定固定端口（推荐，便于记）
kubectl -n monitoring patch svc kps-prometheus --type merge -p \
  '{"spec":{"type":"NodePort","ports":[{"name":"http-web","port":9090,"targetPort":9090,"nodePort":30909},{"name":"reloader-web","port":8080,"targetPort":"reloader-web"}]}}'
kubectl -n monitoring patch svc kps-grafana --type merge -p \
  '{"spec":{"type":"NodePort","ports":[{"name":"http-web","port":80,"targetPort":3000,"nodePort":30300}]}}'
```

浏览器访问任意节点 IP + 端口即可：

- Prometheus：`http://192.168.40.180:30909`
- Grafana：`http://192.168.40.180:30300`（admin / prom-operator）

> 排查用：`kubectl -n monitoring get svc` 里 `kps-prometheus` 的 selector 是 `app.kubernetes.io/name=prometheus` + `operator.prometheus.io/name=kps-prometheus`；Grafana 是 `app.kubernetes.io/name=grafana`。
>
> 注意上面的 patch 只改了 `ports` 里的固定项，`reloader-web:8080` 那条没写 nodePort，K8s 会自动分配一个（实测分到 32462），属于正常现象，不用管。

### 3.5 实测结果（xianchao-k8s，2026-11-16 *22*:10）

这一节是从集群里真实抓出来的数据，不是“预期值”。装完对不上时，逐项比这一张表就能定位是哪个环节断了。

**① Service 与 Endpoints（`kubectl -n monitoring get svc,endpoints`）**

| Service                        | 类型        | 端口                                         | 后端地址                                             |
| ------------------------------ | --------- | ------------------------------------------ | ------------------------------------------------ |
| `kps-prometheus`               | NodePort  | 9090 → 9090（**30909**）、8080 → reloader-web | 10.244.121.15                                    |
| `kps-grafana`                  | NodePort  | 80 → 3000（**30300**）                       | 10.244.121.13                                    |
| `kps-alertmanager`             | ClusterIP | 9093 → 9093、8080 → reloader-web            | 10.244.121.14                                    |
| `kps-kube-state-metrics`       | ClusterIP | 8080 → 8080                                | 10.244.102.75                                    |
| `kps-operator`                 | ClusterIP | 8080 → http                                | 10.244.102.76                                    |
| `kps-prometheus-node-exporter` | ClusterIP | 9100 → 9100                                | **192.168.40.180/181/182**（hostNetwork，3 个主机 IP） |

> `prometheus-operated`、`alertmanager-operated` 是 operator 创建的 headless Service（`clusterIP: None`），供 StatefulSet 的稳定 DNS 用，不要往里加端口。

**② Prometheus targets（浏览器 `http://192.168.40.180:30909/targets`，或接口 `/api/v1/targets?state=any`）**

实测 **22 个 active target，全部 `up=1`，0 个异常**：

| job                                                   | 数量        | 说明                                        |
| ----------------------------------------------------- | --------- | ----------------------------------------- |
| `node-exporter`                                       | 3         | 每节点 1 个，主机 IP + 9100                      |
| `kubelet`                                             | 9         | 每节点 3 个（cAdvisor、kubelet 本体、probe），共 3 节点 |
| `coredns`                                             | 2         | CoreDNS 两副本                               |
| `kps-prometheus` / `kps-alertmanager`                 | 2 / 2     | 自身 + config-reloader 端口                   |
| `kps-grafana` / `kps-operator` / `kube-state-metrics` | 1 / 1 / 1 | 各 1 个                                     |
| `apiserver`                                           | 1         | kube-apiserver                            |


同时 `droppedTargets` 有 **227** 个——这是正常的，代表“发现了但没有对应的 ServiceMonitor/端口映射，因而不抓”。这个数字大不代表故障。

> 因为没有 ServiceMonitor，`kube-controller-manager`、`kube-scheduler`、`kube-etcd`、`kube-proxy` 这 4 个 job 压根不会出现（values 里已关闭），不必去 targets 页面找它们。

**③ 关键 PromQL 实测值**

```promql
node_memory_MemTotal_bytes        # 实测 3.68GiB(master) / 9.68GiB(node1) / 9.68GiB(node2)
node_memory_MemAvailable_bytes    # 实测 2.20 / 7.72 / 8.37 GiB —— 印证了 worker 扩内存已生效
count(kube_node_info)             # 3
count(kube_pod_info)               # 27
up == 0                            # 空结果 = 没有失联 target
```

这张表有个额外用途：**Prometheus 是校验“节点规格是否真的生效”的独立第三方**。之前 Kuboard 页面显示 3.68GiB 是缓存旧值，而 `node_memory_MemTotal_bytes` 来自 node-exporter 直接读 `/proc/meminfo`，不会骗人。

**④ Grafana（`http://192.168.40.180:30300`，admin / prom-operator）**

```bash
# 数据源自动配置（不需要手工加）
curl -u admin:prom-operator http://192.168.40.180:30300/api/datasources
# 实测 2 个：Prometheus(http://kps-prometheus.monitoring:9090, default) + Alertmanager(...:9093)

# 数据源连通性（这一步最容易失败，因为要 Grafana → Prometheus 的集群内网络）
curl -u admin:prom-operator http://192.168.40.180:30300/api/datasources/1/health
# 实测返回 {"status":"OK","message":"Successfully queried the Prometheus API."}

# 内置仪表盘数量
curl -u admin:prom-operator "http://192.168.40.180:30300/api/search?type=dash-db&limit=200"
# 实测 23 个，含 Kubernetes / Compute Resources / Cluster、Node Exporter / Nodes、CoreDNS 等
```

如果你改了 values 里的 `adminPassword` 却还用旧密码登录，会拿到 `401 invalid username or password`——**密码只在首次启动时写入 Grafana 的 sqlite**，改 values 再 upgrade 不会覆盖已有密码（除非 `persistence.enabled: true` 时删 PVC，或关持久化时删 Pod 让它重建）。学习环境因为 `persistence.enabled: false`，删 Pod 即恢复成 values 里的密码。

## 四、动手使用：三件必做练习

### 练习 1：看懂你自己的集群（Node Exporter 仪表盘）

打开 Grafana → Dashboards → `Node Exporter / Nodes`，逐个理解：

- **内存**：used = total - available，对照你扩容后的 9.7 GiB；
- **磁盘 IO / 根分区使用率**：对照之前 `df -h` 的 18%；
- **CPU**：8 核的负载曲线。

> 这一步的意义：之后每装一个组件（Kafka、Doris……）都回来看一次曲线，内存是怎么被逐步吃掉的，一目了然。

### 练习 2：写 5 条 PromQL

在 Prometheus UI（30909）查询框逐条执行并理解：

```promql
# 1. 每个节点的可分配内存剩余
sum by (node) (kube_node_status_allocatable{resource="memory", unit="byte"})

# 2. 每个 namespace 的内存 requests 总和（对照 ResourceQuota）
sum by (namespace) (kube_pod_container_resource_requests{resource="memory"})

# 3. 重启次数最多的 Pod（定位不稳定组件）
topk(5, sum by (pod, namespace) (increase(kube_pod_container_status_restarts_total[1h])))

# 4. 所有 Pod 的 Running/非Running 分布
sum by (phase) (kube_pod_status)

# 5. 某个 Pod 的内存趋势（把 pod 名换成你自己的）
container_memory_usage_bytes{pod=~"kafka-0.*"} / 1024 / 1024
```

### 练习 3：触发并观察一条告警

```bash
# 故意造一个高内存使用的 Pod
# 注意一：polinux/stress 未入 Harbor，需先 push 到 harbor:443/hub/polinux/stress:latest
# 注意二：:latest 默认 imagePullPolicy=Always 会强制回源；而 kubectl run 自 1.18 起已移除
#         --image-pull-policy 参数，只能先生成 YAML 再改。
kubectl run mem-eater -n test --image=harbor:443/hub/polinux/stress:latest \
  --dry-run=client -o yaml \
  -- stress --vm 1 --vm-bytes 900M --vm-hang 300 > /tmp/mem-eater.yaml
sed -i 's/imagePullPolicy: Always/imagePullPolicy: IfNotPresent/' /tmp/mem-eater.yaml
kubectl apply -f /tmp/mem-eater.yaml
```

几分钟内 Grafana/Prometheus 里会看到默认规则（如 KubeContainerWaiting、NodeMemoryHighUtilization 类告警）被触发：

- Prometheus UI → **Alerts** 页：看到告警从 inactive → pending → firing；
- Alertmanager UI（`kubectl port-forward svc/kps-alertmanager 9093:9093`）：看到告警分组展示。

练完记得 `kubectl delete pod mem-eater -n test`。

## 五、验收清单

```
□ 1. kubectl get pods -n monitoring 共 8 个，全部 Running 且 RESTARTS=0
□ 2. Prometheus targets：22 个 active 全 up，`up == 0` 查出来是空结果
□ 3. Grafana 能用 admin / prom-operator 登录，数据源 health 返回 OK，仪表盘列表 23 个
□ 4. 会写 5 条基础 PromQL（能查出 node_memory_MemTotal_bytes 三个节点的值）
□ 5. 触发过一次告警并在 Alerts 页看到 firing
□ 6. kubectl top nodes 与 Grafana 内存曲线数值一致（交叉验证监控没装歪）
```

## 六、常见坑

1. **Prometheus 一直 Pending**：没用学习版 values（默认要求 8Gi PVC + 2Gi 内存），PVC 因无 StorageClass 卡住。先装 local-path（教程 00），再用 `retentionSize: 3GB` + 小 PVC；
2. **dead target（up = 0）**：kube-controller-manager/scheduler/etcd 的 target 在非 kubeadm 控制面配置下抓不到，学习环境直接按 3.2 values 关掉对应开关；
3. **Grafana 内存超限被 OOMKilled**：默认无 limits 时没事，设置 limits 后低于 256Mi 会 OOM，保持在 300Mi；
4. **数据被打爆**：导入大量自定义指标会让 retentionSize 很快填满，Prometheus 会主动截断旧数据——学习环境 3 天保留足够；
5. **port-forward 断了以为服务挂了**：port-forward 是本地隧道，终端一关就断；常驻访问请用 NodePort/Ingress；
6. **K8S 1.25 兼容**：kube-prometheus-stack 用 ≥ 45.x 的 chart（对应 operator v0.62+），太新的 chart 要求 k8s ≥ 1.26 的特性时，锁定版本 `helm install ... --version 48.3.3`；
7. **helm install 卡住 10 分钟，最后 `failed pre-install: timed out waiting for the condition`**：pre-install 的证书 Job（`kps-admission-create`）镜像来自 `registry.k8s.io/ingress-nginx/kube-webhook-certgen`，国内拉不到。解决：`prometheusOperator.admissionWebhooks.enabled=false` 且 `admissionWebhooks.patch.enabled=false`（本教程 values 已关）；
8. **Grafana `ImagePullBackOff`，报的是 `grafana/grafana:10.0.3` 而不是加速地址**：grafana 子 chart 只有 `image.repository`，没有 `image.registry`；写 `registry:` 会被忽略。必须把路径整体写进 repository：`repository: docker.m.daocloud.io/grafana/grafana`；
9. **kube-state-metrics `ImagePullBackOff`，镜像是 `quay.m.daocloud.io/google_containers/...`**：`global.imageRegistry` 覆盖了子 chart 的 registry。删掉 global，改用 `kube-state-metrics.image.registry`；且阿里云 `google_containers` 里没有该镜像（404），改用华为 `swr.cn-north-4.myhuaweicloud.com/ddn-k8s/registry.k8s.io`；
10. **namespace 卡在 `Terminating`，报 `unable to create new content in namespace monitoring because it is being terminated`**：先看是谁没删掉——`kubectl get pods -n monitoring` 若剩一个 `Terminating` 的 Job Pod（如 `kps-admission-create-xxxxx`），对它 `kubectl delete pod -n monitoring <pod> --grace-period=0 --force`；Pod 清空后命名空间会自动收尾。仍卡住再强制清 finalizer：
    ```bash
    kubectl get ns monitoring -o json > /tmp/ns.json
    # 编辑 /tmp/ns.json，把 spec.finalizers 改成 []，status 里只留 phase
    kubectl replace --raw "/api/v1/namespaces/monitoring/finalize" -f /tmp/ns.json
    ```
    注意：强制清 finalizer 会残留该命名空间内的对象（如 CRD 实例），生产慎用。
11. **`kps-operator` 一直 ContainerCreating，几十秒的活卡了几十分钟**（最隐蔽的一个坑）：关了 `admissionWebhooks.enabled` 只删掉了证书 Job，但 `prometheusOperator.tls.enabled` 默认还是 `true`，operator Deployment 仍会挂载 `secretName: kps-admission`。该 Secret 由证书 Job 生成，Job 没了 → **Secret 永远不存在 → FailedMount → operator 起不来 → `Prometheus`/`Alertmanager` 两个 CR 没人 reconcile → 整条链路停摆**，而 `kubectl get pods` 只显示 `ContainerCreating`，没有任何显式报错。必须两个一起关：
    ```yaml
    prometheusOperator:
      admissionWebhooks:
        enabled: false
        patch: {enabled: false}
      tls:
        enabled: false        # 关键：不关就会挂载不存在的 kps-admission Secret
    ```
    判断方法：`kubectl describe pod -n monitoring <operator-pod>` 看 Events 里有 `MountVolume.SetUp failed ... secret "kps-admission" not found`；或直接 `kubectl get secret -n monitoring` 查有没有 `kps-admission`。
12. **改了 `grafana.adminPassword` 但登录报 `401 invalid username or password`**：这个密码只在 Grafana **首次启动**时写进 `grafana.db`，之后改 values 再 `helm upgrade` 不会改已有密码（values 里的值只是注入成 `GF_SECURITY_ADMIN_PASSWORD` 环境变量，而 Grafana 一旦已有库就以库为准）。学习环境 `persistence.enabled: false`，直接 `kubectl delete pod -n monitoring -l app.kubernetes.io/name=grafana` 让它重建即可恢复成 values 里的密码；开了持久化的环境需要进容器 `grafana-cli admin reset-admin-password`。
13. **22 个 target 里有 2 个 `kps-prometheus` / 2 个 `kps-alertmanager`，不是重复**：一个抓业务端口（9090/9093），一个抓 `reloader-web`（8080）。Service 里两个端口名各对应一条 target，属正常。

## 七、官方文档与排障入口

- kube-prometheus-stack Chart 文档：<https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack（README> 的 values 表必读）
- Prometheus 官方文档：<https://prometheus.io/docs/introduction/overview/>
- PromQL 教程：<https://prometheus.io/docs/prometheus/latest/querying/basics/>
- Grafana 官方文档：<https://grafana.com/docs/grafana/latest/>
- 排障位置：Prometheus UI → Status/Targets 看抓取失败原因；Operator Pod 日志看 CR 校验错误；Alertmanager UI 看告警路由
- 社区：<https://github.com/prometheus-operator/prometheus-operator/issues> ；prometheus-community/charts 的 GitHub Discussions

## 八、与后续教程的衔接

- 教程 03 Kafka：装 kafka-exporter 后，消费积压（lag）曲线是实时链路排障的第一入口；
- 教程 06 Flink：Flink UI 的指标可配 Prometheus reporter，背压与 checkpoint 时长可视化；
- 教程 10 Doris：FE/BE 自带 Prometheus 端点（8030/8040），`ServiceMonitor` 两个 CR 即接入；
- 主方案 V2.0 的运维手册章节：生产环境监控告警的完整规范（分级告警、值班路由、保留周期）以它为准。

## 九、附录：国内网络下的安装路径

三个境外依赖要分别解决，**不要混为一谈**：chart 仓库（GitHub Pages）、镜像仓库（quay.io / registry.k8s.io / docker.io）、准入 webhook 的证书镜像。

### A. chart 仓库不可达

`helm repo add prometheus-community https://prometheus-community.github.io/helm-charts` 报 `context deadline exceeded`——该地址托管在 GitHub Pages，与 Helm 配置无关，重试无效。两条路：

```bash
# A1 换国内镜像源（把 chart 包也做了反代，不是只镜像索引）
helm repo add prometheus-community https://helm-charts.itboon.top/prometheus-community
helm repo update
helm search repo prometheus-community/kube-prometheus-stack --versions | head -3

# A2 直接拉到本地再用相对路径（等价于 repo add + install，但少一层依赖）
helm pull prometheus-community/kube-prometheus-stack --version 48.3.3 --untar
```

> 工作区里那份 `offline/prometheus/kube-prometheus-stack-48.3.3.tgz`（467 KB）就是 A2 的产物，只是它在 Windows 上，**不在 master 的 `/root` 下**——直接 `helm install ./kube-prometheus-stack-48.3.3.tgz` 会报 `path not found`。要用就先 `scp` 上去，或者干脆用 A1 的仓库方式（不必传文件）。

### B. 镜像拉不到（这一步最容易改错）

**先看清楚要哪些镜像，不要凭猜**：

```bash
helm template kps prometheus-community/kube-prometheus-stack -n monitoring \
  --version 48.3.3 -f values-learning-cn.yaml | grep -E "^\s+image:" | sort -u
```

**正确的覆盖方式（逐组件写 registry）**：

```yaml
# ✅ 正确：每个组件显式指定 registry
prometheusOperator:
  image: {registry: quay.m.daocloud.io, repository: prometheus-operator/prometheus-operator, tag: v0.66.0}
  prometheusConfigReloader:
    image: {registry: quay.m.daocloud.io, repository: prometheus-operator/prometheus-config-reloader, tag: v0.66.0}

prometheus:
  prometheusSpec:
    image: {registry: quay.m.daocloud.io, repository: prometheus/prometheus, tag: v2.45.0}

alertmanager:
  alertmanagerSpec:
    image: {registry: quay.m.daocloud.io, repository: prometheus/alertmanager, tag: v0.25.0}

grafana:
  image:
    repository: docker.m.daocloud.io/grafana/grafana   # ⚠️ 没有 registry 字段，必须整条写进 repository
    tag: 10.0.3
  sidecar:
    image: {repository: quay.m.daocloud.io/kiwigrid/k8s-sidecar, tag: 1.24.6}

kube-state-metrics:
  image:
    registry: swr.cn-north-4.myhuaweicloud.com/ddn-k8s/registry.k8s.io
    repository: kube-state-metrics/kube-state-metrics
    tag: v2.9.2

prometheus-node-exporter:
  image: {registry: quay.m.daocloud.io, repository: prometheus/node-exporter, tag: v1.6.0}
```

```yaml
# ❌ 错误：用 global.imageRegistry 一把梭
global:
  imageRegistry: quay.m.daocloud.io
```

|                                                                                             |                                                                                                                                                                                                                                                          |
| ------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 为什么错：`kube-state-metrics`、`prometheus-node-exporter` 的镜像是 \`{{ .Values.global.imageRegistry | default .Values.image.registry }}/{{ .Values.image.repository }}`拼出来的，**global 一旦有值就压过子 chart 自己的 registry**，于是 KSM 变成`quay.m.daocloud.io/google_containers/kube-state-metrics`（该路径不存在，403）。这个错误在 `kubectl get pods`上只表现为`ImagePullBackOff\`，很容易误判成网络问题。 |


**顺手记住：验证镜像路径不用真去拉**，直接打 registry 的 manifest 接口最快：

```bash
curl -s -o /dev/null -w "%{http_code}\n" \
  -H "Accept: application/vnd.docker.distribution.manifest.v2+json" \
  https://quay.m.daocloud.io/v2/prometheus/node-exporter/manifests/v1.6.0
# 200 = 路径存在；401 = 需要 token（正常）；403/404 = 这个站没有该仓库
```

本次实测结论：`quay.m.daocloud.io/prometheus*` 全部可用；`docker.m.daocloud.io/grafana/grafana:10.0.3` 可用；阿里云 `google_containers` 里**没有** kube-state-metrics（404），必须用华为 `swr.cn-north-4.myhuaweicloud.com/ddn-k8s/registry.k8s.io`。

### C. 镜像完全拉不动时：离线导入

在一台能出网的机器（或某个能拉的节点）上拉好，导出成 tar，再分发导入：

```bash
# 首选：直接从 Harbor 拉（三节点 containerd 已信任 harbor:443）
crictl pull harbor:443/quay/prometheus/node-exporter:v1.6.0
# 兜底：离线导入
ctr -n k8s.io images export node-exporter.tar harbor:443/quay/prometheus/node-exporter:v1.6.0
scp node-exporter.tar root@192.168.40.182:/root/ && ssh 192.168.40.182 ctr -n k8s.io images import /root/node-exporter.tar
```

> 注意：**导入的镜像名字必须和 Pod 请求的名字完全一致**。本次就踩过——节点上导入了 `docker.m.daocloud.io/grafana/grafana:10.0.3`，但旧 Pod 请求的是 `grafana/grafana:10.0.3`，名字对不上，kubelet 照样 ImagePullBackOff，必须让 Helm 重新渲染一次才会命中本地缓存。

### D. 三条不要做

1. 不要为了绕网络去加 `--skip-crds`——没有 CRD 时 `Prometheus`/`Alertmanager` 两个 CR 会被静默忽略，装完看着 Pod 少了却不知道原因；
2. 不要在 values 里同时写 `global.imageRegistry` 和组件级 `registry`，两者优先级不同，结果不可预期；
3. 不要用 `--atomic` 做第一次安装——失败自动回滚会把现场清掉，反而看不出错在哪一步。

## 十、附录：本次安装的完整命令回放

按顺序执行，每一步都有可验证的输出，出问题时能定位到具体环节。

```bash
# 0. 确认集群与前置（local-path 已装、节点 Ready）
kubectl get nodes
kubectl get sc

# 1. 加镜像源并锁定版本（k8s 1.25 必须锁 48.3.3，不锁会拉到要求 1.26+ 的新 chart）
helm repo add prometheus-community https://helm-charts.itboon.top/prometheus-community
helm repo update
helm search repo prometheus-community/kube-prometheus-stack --versions | head -3

# 2. 写 values（本教程 3.2 全文），先渲染校验，不落地任何对象
helm template kps prometheus-community/kube-prometheus-stack -n monitoring \
  --version 48.3.3 -f values-learning-cn.yaml > render-check.yaml
grep -cE "kps-admission|tls-secret" render-check.yaml   # 必须是 0
grep -E "^\s+image:" render-check.yaml | sort -u        # 逐条确认走的是加速站

# 3. 安装（upgrade --install 可幂等修复上次失败的 release）
helm upgrade --install kps prometheus-community/kube-prometheus-stack \
  --version 48.3.3 -n monitoring --create-namespace \
  -f values-learning-cn.yaml --timeout 15m

# 4. 验收（三件事都要看，只看 Pod 不够）
kubectl get pods -n monitoring -o wide
kubectl get prometheus,alertmanager -n monitoring      # RECONCILED=True / AVAILABLE=True
helm list -n monitoring                                 # STATUS=deployed
```

最终状态（实测）：`helm rev 2 / deployed`，8 个 Pod 全 Running 且 RESTARTS=0，22 个 target 全 up。

> 一个反直觉的点：`kubectl get pods` 全 Running **不代表装好了**。真正判据是 `kubectl get prometheus` 的 `RECONCILED=True`——它说明 operator 已经把 CR 处理成了 StatefulSet + Service。Pod 起来了但 RECONCILED=False，通常意味着 operator 自身有问题（比如挂了不存在的 Secret）。

