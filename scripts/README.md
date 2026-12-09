# scripts —— 运维脚本与补丁

本目录是这套环境**真实用过**的脚本，不是示例。每条都对应一次具体的故障处理，脚本头部注释里写了现象、根因和验证方法。

所有脚本都假定：**在 master 节点（`192.168.40.180`）上、以能执行 `kubectl` 的用户运行**。

```bash
git clone <repo> && cd dataphin-on-k8s/scripts
chmod +x *.sh
./preflight-check.sh
```

---

## 一览

| 脚本 | 用途 | 何时用 |
|---|---|---|
| [`preflight-check.sh`](preflight-check.sh) | 一键巡检：节点/K 水位/异常 Pod/PVC/Warning 事件/证书 | 任何"感觉不对"的时候，先跑这个 |
| [`dump-cluster-state.sh`](dump-cluster-state.sh) | 导出环境快照为 markdown（文档里所有"实测值"由它产出） | 写文档、交接、报障 |
| [`patch-scheduling.sh`](patch-scheduling.sh) | 用 `nodeSelector` 固化 DataHub / Trino 落位，含回滚 | 内存打架、OOM、Pod 漂移 |
| [`scale-datahub.sh`](scale-datahub.sh) | DataHub 6 组件整体启停（省 3.6 GiB 内存） | 做数仓跑数时停、做血缘实验时开 |
| [`fix-ds-jvm.sh`](fix-ds-jvm.sh) | 修 DS `Master OverLoad` 假过载（`-XX:-UseContainerSupport`） | 工作流点运行无实例 |
| [`fix-ds-rbac.sh`](fix-ds-rbac.sh) | 修 DS 两处 RBAC：ConfigMap informer 刷错 / Job 403 | 日志被刷满、Shell 路线调 API 403 |
| [`trino-maintenance.sh`](trino-maintenance.sh) | 调大 `query.max-history`、重启 worker 释放堆 | 血缘回溯、node 内存冲高 |
| [`check-images.sh`](check-images.sh) | 发布前自检：md 图片引用是否存在 / 大小写 / 外链 / SVG 外部资源 | 推 GitHub 之前 |
| [`registries/`](registries/) | 镜像仓库配置原文：containerd `certs.d`、Docker `daemon.json` | 新建节点、换加速源、Harbor 换地址 |

---

## 三个必须成对记住的约束

这套环境只有 3 台小 VM，所有"奇怪现象"几乎都源于下面三条。改任何一项前，先回看这里。

### 1. DataHub 与 Trino 不能同节点

DataHub 的 PVC 是 `local-path`，PV 用 `nodeAffinity` **绑死节点**，迁不走；Trino worker 堆能涨到 6 G。两者挤一台必 OOM。

```bash
./patch-scheduling.sh standard    # DataHub -> node1，trino-worker -> node2
./patch-scheduling.sh show        # 随时核对
```

> `trino-coordinator` 是无状态 Deployment，不固化（漂移后重新调度即可）；只有 `worker` 和 DataHub 必须钉死。

### 2. StatefulSet 的 Pending Pod 不会因 selector 变更自动重建

改了 `sts` 的 `nodeSelector` 之后，已 Pending 的 Pod **仍然按旧约束**卡着，必须 `kubectl delete pod` 才会重新调度。`patch-scheduling.sh` 已自动处理（按 Pod 名前缀清理 Pending）。

### 3. DS 的 JVM 堆必须小于容器 limit，且必须开容器感知

`-XX:-UseContainerSupport` 会让 JVM 把宿主机内存当上限，DS 的指标采集却按容器 limit 折算，于是算出 155% 内存使用率 → 触发自我保护 → 任何工作流都不产生实例。这是最隐蔽的一个坑。

```bash
./fix-ds-jvm.sh --check    # 先看
./fix-ds-jvm.sh            # 再修
```

---

## 与 manifests 的分工

- `scripts/*.sh`：**动作**（巡检、打补丁、启停、重启）
- [`../manifests/`](../manifests/)：**声明式对象**（SQL、CronJob、RBAC YAML）

RBAC 这类"一次 apply 长期有效"的东西放 `manifests/`，脚本只负责调用它（`fix-ds-rbac.sh` 会优先读 `../manifests/*.yaml`，找不到才内联兜底）。
