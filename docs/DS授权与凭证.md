# DolphinScheduler 工作流授权与凭证完整记录（2026-12-08 实测）

> 目的：把本次 DS 工作流配置涉及的**授权动作**和**凭证参数**白纸黑字记录下来。
> 集群重建、DS Pod 重建、换人接手时，照本文恢复即可，不用翻聊天记录。

---

## 一、为什么需要授权

DS 用的是 `standalone-server:3.2.1` 单镜像，容器里**没有 kubectl / sshpass**，但具备两个关键条件：

- 有 `curl`
- 自动挂载了本命名空间（dolphinscheduler）的 **default ServiceAccount token**：
  `/var/run/secrets/kubernetes.io/serviceaccount/token`

所以 SeaTunnel 入湖节点走 **Shell 节点用 curl 调 K8S API** 创建 Job 并轮询状态。但 K8S 默认 RBAC 下，`dolphinscheduler` 的 default SA 对 `seatunnel` ns 的 Job **没有任何权限**——curl 直接返回 `403 Forbidden`。必须显式授权，这就是 `ds-job-runner` 这套 Role/RoleBinding 的由来。

---

## 二、RBAC 授权定义（已应用到集群）

完整 YAML（本地 `working/dw-model/ds-rbac.yaml`，master `/tmp/ds-rbac.yaml`）：

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ds-job-runner
  namespace: seatunnel
rules:
  - apiGroups: ["batch"]
    resources: ["jobs"]
    verbs: ["get", "list", "watch", "create", "delete"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ds-job-runner
  namespace: seatunnel
subjects:
  - kind: ServiceAccount
    name: default
    namespace: dolphinscheduler
roleRef:
  kind: Role
  name: ds-job-runner
  apiGroup: rbac.authorization.k8s.io
```

**应用命令：**

```bash
kubectl apply -f ds-rbac.yaml
```

**验证命令（2026-12-08 实测 5 项全 yes）：**

```bash
for v in get list watch create delete; do
  printf "can-i %-6s jobs: " "$v"
  kubectl auth can-i $v jobs -n seatunnel \
    --as=system:serviceaccount:dolphinscheduler:default
done
```

实测输出：

```
can-i get    jobs: yes
can-i list   jobs: yes
can-i watch  jobs: yes
can-i create jobs: yes
can-i delete jobs: yes
```

**确认资源已创建：**

```bash
kubectl -n seatunnel get role,rolebinding ds-job-runner
```

实测输出：

```
NAME                                           CREATED AT
role.rbac.authorization.k8s.io/ds-job-runner   2026-12-08T04:22:24Z

NAME                                                  ROLE               AGE   SERVICEACCOUNTS
rolebinding.rbac.authorization.k8s.io/ds-job-runner   Role/ds-job-runner  15m   dolphinscheduler/default
```

---

## 二之二、DS ConfigMap 只读授权（2026-12-09 新增）

**背景**：DS 3.2.1 的 K8S 插件会在**本命名空间**（`dolphinscheduler`）用 informer 持续 watch ConfigMap。默认 SA 没权限时，Reflector 每秒重试、每秒打一条
`V1ConfigMap#Reflector loop failed unexpectedly`，实测累计 3720+ 条，持续污染日志并空耗 CPU。补一个只读 Role 即可根治。

**YAML（本地 `working/dw-model/ds-configmap-rbac.yaml`）：**

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: ds-configmap-reader
  namespace: dolphinscheduler
rules:
  - apiGroups: [""]
    resources: ["configmaps"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: ds-configmap-reader
  namespace: dolphinscheduler
subjects:
  - kind: ServiceAccount
    name: default
    namespace: dolphinscheduler
roleRef:
  kind: Role
  name: ds-configmap-reader
  apiGroup: rbac.authorization.k8s.io
```

**应用 + 验证：**

```bash
kubectl apply -f ds-configmap-rbac.yaml
for v in get list watch; do
  printf "can-i %-5s configmaps -n dolphinscheduler: " "$v"
  kubectl auth can-i $v configmaps -n dolphinscheduler \
    --as=system:serviceaccount:dolphinscheduler:default
done
# 预期三项全 yes
```

**实测结果（2026-12-09 16:33）**：apply 后 API Server 侧**热生效**，无需重启 DS；informer 最后一条报错停在 `16:33:19`，之后不再出现，日志恢复只有正常心跳。

> 说明：这与 `ds-job-runner` 是**两套独立授权**——前者（batch/jobs，seatunnel ns）给 Shell 节点建 Job，后者（configmaps，dolphinscheduler ns）只消除 informer 报错。当前走纯 SQL 路线时前者其实用不到，但保留不影响。

---

## 三、权限范围说明（最小权限）

| 项目 | 值 |
|---|---|
| Role 名 | `ds-job-runner` / `ds-configmap-reader` |
| 作用域 | `seatunnel`（jobs）/ `dolphinscheduler`（configmaps） |
| 授权对象 | `dolphinscheduler` ns 的 `default` ServiceAccount |
| API 组 | `batch`（jobs）/ 核心组 `""`（configmaps） |
| 资源 | `jobs` / `configmaps` |
| 动作 | jobs：`get`/`list`/`watch`/`create`/`delete`；configmaps：`get`/`list`/`watch` |
| 不含 | cronjobs、pods、logs（configmaps 仅只读，不含写） |

> 为什么不含 cronjobs：Shell 脚本把完整 Job manifest 内嵌后用 `generateName` 直接 POST Job，不依赖 CronJob；也不读 Pod 日志，只轮询 Job 的 `.status.succeeded / .status.failed`。所以这 5 个动词就是最小集。

---

## 四、集群重建后如何恢复

集群或 DS 重建后（SA token 会重新挂载，但 RBAC 不会自动恢复），按顺序执行：

```bash
# 1. 重新应用 RBAC（两套都要）
kubectl apply -f ds-rbac.yaml            # seatunnel ns 的 jobs 权限（Shell 路线用）
kubectl apply -f ds-configmap-rbac.yaml  # dolphinscheduler ns 的 configmaps 只读（消 informer 报错）

# 2. 验证权限
for v in get list create delete; do
  kubectl auth can-i $v jobs -n seatunnel \
    --as=system:serviceaccount:dolphinscheduler:default
done
for v in get list watch; do
  kubectl auth can-i $v configmaps -n dolphinscheduler \
    --as=system:serviceaccount:dolphinscheduler:default
done
# 全 yes 即可继续在 DS 页面配置工作流
```

若 `can-i` 返回 no，检查：

```bash
kubectl -n seatunnel get rolebinding ds-job-runner -o yaml            # subject 是否指向 dolphinscheduler/default
kubectl -n dolphinscheduler get rolebinding ds-configmap-reader -o yaml
kubectl -n dolphinscheduler get sa default                            # SA 是否存在
```

---

## 五、凭证与连接参数汇总（本次工作流涉及）

| 用途 | 位置 / URL | 账号 | 密码 |
|---|---|---|---|
| DS 登录 UI | `http://192.168.40.180:31345/dolphinscheduler/ui` | `admin` | `dolphinscheduler123` |
| DS → Trino 数据源 | `jdbc:trino://trino.trino.svc.cluster.local:8080/iceberg` | `runner` | 空（本集群 Trino 无认证） |
| K8S API（Shell 节点） | 容器内 `/var/run/secrets/kubernetes.io/serviceaccount/token` | `system:serviceaccount:dolphinscheduler:default` | token 文件自动挂载，无需手填 |
| Trino 驱动类 | DS 数据源下拉选 **Trino** | `io.trino.jdbc.TrinoDriver` | 镜像自带 `trino-jdbc-402.jar` |

> 其他组件（PG / Harbor / MinIO / 节点 SSH）的凭证见项目长期记忆 `MEMORY.md` 与各组件教程文档，此处只列 DS 工作流直接用到的。

---

## 六、配置检查清单

- [ ] RBAC 已 apply，`can-i` 5 项全 yes（jobs）+ 3 项全 yes（configmaps）
- [ ] DS 日志无 `Reflector loop failed` 刷屏（有则说明 configmaps 权限没生效）
- [ ] Trino 数据源测试连接通过（类型选 Trino，不是 Presto）
- [ ] 5 个 Shell 节点分别贴 `ds-scripts/ds-shell-st-*.sh`（不要混用）
- [ ] 8 个 SQL 节点分别贴 `sql/01..08_*.sql`
- [ ] 工作流已保存 → 上线 → 运行
- [ ] 跑完点**导出**备份（DS 用 H2 内存库，Pod 重建会丢工作流定义）
