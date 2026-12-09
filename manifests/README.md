# manifests —— 可直接 apply 的部署清单

这里的 YAML **全部来自本集群 `kubectl get -o yaml` 导出**，只是剥掉了 `uid` / `resourceVersion` / `status` / `managedFields` / 绑定的 `volumeName` 这些"只对原集群有意义"的字段。

导出的每个文件都做过 **`kubectl apply --dry-run=server`** 校验（见文末"校验记录"），不是手抄的样例。

---

## 目录

| 路径 | 内容 | 部署方式 |
|---|---|---|
| [`00-namespaces.yaml`](00-namespaces.yaml) | 13 个组件命名空间（一组件一 ns） | `kubectl apply` |
| [`base/local-path-storage.yaml`](base/local-path-storage.yaml) | local-path 动态存储（默认 StorageClass，含 ClusterRole/Binding） | `kubectl apply` |
| [`base/metrics-server.yaml`](base/metrics-server.yaml) | metrics-server（`kubectl top` 的数据来源） | `kubectl apply` |
| [`base/ingress-nginx.yaml`](base/ingress-nginx.yaml) | ingress-nginx（NodePort 30280/31516，含 RBAC；admission webhook 未启用） | `kubectl apply` |
| [`01-minio.yaml`](01-minio.yaml) | MinIO（Deployment + NodePort 30900/30901 + PVC 20Gi） | `kubectl apply` |
| [`02-postgresql.yaml`](02-postgresql.yaml) | PostgreSQL 15.6（StatefulSet + Secret + 双 Service） | `kubectl apply` |
| [`04-iceberg.yaml`](04-iceberg.yaml) | Iceberg REST Catalog 1.6.0（NodePort 30818） | `kubectl apply` |
| [`09-kyuubi.yaml`](09-kyuubi.yaml) | Kyuubi 1.9.2（binary 镜像 + initContainer 补 jar） | `kubectl apply` |
| [`10-doris.yaml`](10-doris.yaml) | doris-operator（含 leader-election RBAC）+ `DorisCluster` CR（FE/BE 各 1 副本） | 先装 CRD，再 apply |
| [`11-dolphinscheduler.yaml`](11-dolphinscheduler.yaml) | DolphinScheduler 3.2.1 standalone（NodePort 31345） | `kubectl apply` |
| [`helm-values/`](helm-values/) | 6 个 Helm chart 的**实际 values**（组件侧的真实覆盖项） | `helm install -f` |
| [`sql/`](sql/) | 13 个跑数 SQL（5 ODS + DWD + 3 DWS + 4 ADS） | Trino 执行 |
| [`dw-jobs.yaml`](dw-jobs.yaml) | 8 条 CronJob（5 入湖 + 3 跑数，默认 `suspend: true`） | `kubectl apply` |
| [`ds-rbac.yaml`](ds-rbac.yaml) | DS 提交 Job 所需的 Role/RoleBinding | `kubectl apply` |
| [`ds-configmap-rbac.yaml`](ds-configmap-rbac.yaml) | DS 读 ConfigMap 的授权（消除 informer 刷错） | `kubectl apply` |

> 为什么有些组件是 YAML、有些是 `helm-values`？因为它们本来就是用 Helm 装的（Trino / DataHub / APISIX / 监控 / Spark Operator）。对这类组件，导出渲染后的全量 YAML 有几百 KB 且不可维护，**给 values 才是可复现的方式**。

---

## 用法

### 前置：镜像必须先到 Harbor

所有清单里的镜像前缀都是 `harbor:443/...`（极少数是公共加速地址）。**没搭 Harbor 直接 apply，会全部 `ImagePullBackOff`**。
镜像清单与同步脚本见 [`../offline/harbor/`](../offline/) 与教程 00。

### 路径 A：只跑主链路（推荐先走这条）

```bash
# 0. 集群底座
kubectl apply -f manifests/00-namespaces.yaml
kubectl apply -f manifests/base/local-path-storage.yaml
kubectl apply -f manifests/base/metrics-server.yaml

# 1. 存储 + 元数据库 + Catalog + 集成 + 查询 + 调度
kubectl apply -f manifests/01-minio.yaml
kubectl apply -f manifests/02-postgresql.yaml
kubectl apply -f manifests/04-iceberg.yaml

# 2. Trino 用 Helm（values 已给全）
helm repo add trino https://trinodb.github.io/charts
helm install trino trino/trino -n trino -f manifests/helm-values/trino.yaml

# 3. 调度 + 治理
kubectl apply -f manifests/11-dolphinscheduler.yaml
helm repo add datahub https://helm.datahubproject.io/
helm install prerequisites datahub/datahub-prerequisites -n datahub -f manifests/helm-values/datahub-prerequisites.yaml
helm install dh datahub/datahub -n datahub -f manifests/helm-values/datahub.yaml
```

### 路径 B：全量

在路径 A 基础上补 `09-kyuubi` / `10-doris` / `13-apisix` / `14-monitoring`：

```bash
kubectl apply -f manifests/09-kyuubi.yaml

kubectl create -f https://raw.githubusercontent.com/selectdb/doris-operator/master/config/crd/bases/doris.selectdb.com_dorisclusters.yaml
kubectl apply -f manifests/10-doris.yaml          # operator 先就绪，CR 才会被 reconcile

helm repo add apisix https://apache.github.io/apisix-helm-chart
helm install apisix apisix/apisix -n apisix -f manifests/helm-values/apisix.yaml

helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install kps prometheus-community/kube-prometheus-stack -n monitoring \
  -f manifests/helm-values/kube-prometheus-stack.yaml
```

### 顺序为什么这么排

```
local-path / metrics-server        ← 所有 PVC 与 kubectl top 都依赖
   └─ MinIO + PostgreSQL           ← 存储底座
        └─ Iceberg REST            ← 要 MinIO 的桶 + PG 的 catalog 库
             ├─ Trino              ← 读 Iceberg + 直连 PG
             │    └─ DS / DataHub  ← 跑数与采集都需要 Trino
             └─ SeaTunnel(Job)     ← 入湖
```

---

## 三件必须知道的事

1. **`02-postgresql.yaml` 里的 Secret 是演示密码**（`wo307044`，base64）。生产请换成 Secret 管理方案。
2. **`local-path` 的 PV 会绑死节点**。PVC 一旦被某节点上的 PV 绑定，Pod 就只能调度到那台——这是本项目 80% 调度问题的根源，详见主文档第十二章。
3. **`nodeSelector` 不在这些清单里**。Trino worker（钉 node2）、DataHub 6 组件（钉 node1）都是安装后打的补丁，因为它们是"这台机器内存不够"的临时妥协，不属于组件标准配置。需要时用 [`../scripts/patch-scheduling.sh`](../scripts/patch-scheduling.sh)。

---

## 校验记录

导出后在真实集群做过一次服务端 dry-run（不落盘，只过 API 校验）：

```
OK   ./00-namespaces.yaml        13 个 Namespace
OK   ./01-minio.yaml             3 个对象
OK   ./02-postgresql.yaml        4 个对象
OK   ./04-iceberg.yaml           2 个对象
OK   ./09-kyuubi.yaml            3 个对象
OK   ./10-doris.yaml             5 个对象（含 DorisCluster CR）
OK   ./11-dolphinscheduler.yaml  2 个对象
OK   ./base/ingress-nginx.yaml   14 个对象（含 RBAC）
OK   ./base/local-path-storage.yaml 5 个对象（含 ClusterRole/Binding）
OK   ./base/metrics-server.yaml  2 个对象
OK   ./ds-configmap-rbac.yaml    2 个对象
OK   ./ds-rbac.yaml              2 个对象
OK   ./dw-jobs.yaml              6 个对象
```

复现：

```bash
for f in $(find manifests -name '*.yaml' | grep -v helm-values); do
  kubectl apply --dry-run=server -f "$f" || echo "FAIL $f"
done
```

> 校验只能证明"字段合法、能提交给 API"，不能证明"你的环境跑得起来"——镜像、内存、存储仍是三道关。
