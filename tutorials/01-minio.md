# 教程01：MinIO 对象存储

> 目标：在集群里跑起 MinIO，建 2 个桶，能上传/下载对象。
> 耗时：约 10 分钟。所有命令可直接复制执行。

**怎么读这篇文档**

| 你看到的 | 含义 |
|---|---|
| 正文里的命令块 | 按顺序照敲，不用理解也能跑通 |
| 「期望输出」 | 用来判断这一步成功没 |
| 带【本环境】的说明 | 只对你这套集群成立（Harbor、local-path），不是通用知识 |
| 文末附录 | 原理、坑、实操记录、进阶方案。**第一次做可以完全跳过** |

---

## 一、它是什么（30 秒）

MinIO 是 S3 协议兼容的对象存储 —— 用 HTTP 存文件的"网盘服务"。

在大数据栈里它替代 HDFS，叫"湖仓底座"：Iceberg 的表数据、Spark/Flink 的 checkpoint、作业日志，全都落在这里。后面的 Iceberg、SeaTunnel、Spark、Trino 都要连它。

三个词记住就够：

- **Bucket（桶）** = 顶层文件夹，`warehouse` 这个桶以后就是数据湖的根目录
- **Access Key / Secret Key** = 程序连接用的账号密码
- **纠删码** = 生产环境的多副本保护，学习阶段用不上（单盘）

---

## 二、动手前先确认两件事

```bash
kubectl get nodes
kubectl get sc
```

**期望输出**：3 个节点全是 `Ready`；有一条带 `(default)` 的 StorageClass（本环境是 `local-path`）。

如果 `kubectl get sc` 是空的，PVC 会永远 Pending —— 先回头做教程 00 的阶段 0。

---

## 三、操作步骤

### Step 1 建命名空间

```bash
kubectl create namespace minio
```

期望输出：`namespace/minio created`

（如果报 `AlreadyExists` 说明之前建过，直接往下走，不用管。）

### Step 2 准备清单文件

保存为 `minio.yaml`。这个文件里是三段，分别负责「存储 / 程序 / 端口」：

```yaml
# ── 第 1 段：申请 20Gi 存储（数据落在哪块盘由 StorageClass 决定）
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: minio-data
  namespace: minio
spec:
  accessModes: ["ReadWriteOnce"]
  resources:
    requests:
      storage: 20Gi
---
# ── 第 2 段：MinIO 本体
apiVersion: apps/v1
kind: Deployment
metadata:
  name: minio
  namespace: minio
spec:
  replicas: 1
  selector:
    matchLabels: { app: minio }
  template:
    metadata:
      labels: { app: minio }
    spec:
      containers:
        - name: minio
          image: harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z
          args: ["server", "/data", "--console-address", ":9001"]
          env:
            - name: MINIO_ROOT_USER
              value: admin
            - name: MINIO_ROOT_PASSWORD
              value: minio12345        # 学习用，生产必须换强密码
          ports:
            - containerPort: 9000      # S3 API，程序走这个
            - containerPort: 9001      # Web 控制台，人走这个
          volumeMounts:
            - name: data
              mountPath: /data
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: minio-data
---
# ── 第 3 段：对外开两个固定端口
apiVersion: v1
kind: Service
metadata:
  name: minio
  namespace: minio
spec:
  type: NodePort
  selector: { app: minio }
  ports:
    - { name: api, port: 9000, targetPort: 9000, nodePort: 30900 }
    - { name: console, port: 9001, targetPort: 9001, nodePort: 30901 }
```

【本环境】镜像前缀 `harbor:443/hub/...` 是你自建 Harbor 的地址，别改成 `minio/minio`（原因见附录 A）。

### Step 3 部署

```bash
kubectl apply -f minio.yaml
```

期望输出三行 `created`：persistentvolumeclaim / deployment / service。

### Step 4 等它就绪

```bash
kubectl -n minio get pod -w
```

期望输出：`minio-xxxxx   1/1   Running`。看到 Running 后按 `Ctrl+C` 退出。

首次启动约 10~30 秒（要拉镜像、挂盘）。如果停在 `ContainerCreating` 超过 1 分钟，看附录 B 第 2 条。

### Step 5 打开控制台

浏览器访问（把 IP 换成你任意一个节点）：

```
http://192.168.40.180:30901
```

账号 `admin`，密码 `minio12345`。

【本环境】必须用节点 IP，**不能用 `127.0.0.1`** —— NodePort 由 kube-proxy 转发，只监听节点网卡。

后续组件统一走 Ingress（域名 + 30280），MinIO 想一起统一的话，按教程 00 的 5.3 加一个 Ingress 指向同一个 Service，之后就能用 `http://minio.k8s.local:30280`。两条路并存，不冲突。

登录后能看到一个空界面，这就是 MinIO 的全部功能入口。

### Step 6 用 mc 建桶、传文件

`mc` 是官方命令行客户端，等价于操作 S3 的 `aws cli`。用一个一次性 Pod 执行，分三步：**跑 → 看输出 → 删**。

先执行（这行只是把 Pod 创建出来，命令在 Pod 内跑）：

```bash
kubectl -n minio run mc-init --restart=Never \
  --image=harbor:443/hub/minio/mc:latest \
  --command -- /bin/sh -c '
    set -e
    mc alias set local http://minio.minio.svc.cluster.local:9000 admin minio12345
    mc mb -p local/warehouse
    mc mb -p local/tmp
    echo "hello minio" > /tmp/test.txt
    mc cp /tmp/test.txt local/warehouse/
    mc ls local/warehouse/
  '
```

期望输出：`pod/mc-init created`

再等它跑完并看结果：

```bash
kubectl -n minio wait --for=jsonpath='{.status.phase}'=Succeeded pod/mc-init --timeout=90s
kubectl -n minio logs mc-init
```

期望输出：先 `pod/mc-init condition met`，然后是这三行：

```
Added `local` successfully.
Bucket created successfully `local/warehouse`.
[日期]    12B STANDARD test.txt
```

三行分别代表：连接成功 → 桶建好 → 对象上传成功。

最后删掉这个一次性 Pod：

```bash
kubectl -n minio delete pod mc-init
```

【本环境】`mc mb -p` 对已存在的桶不报错，所以这条命令可以反复执行，不会因为重复建桶失败。

### Step 7 回浏览器确认

刷新控制台 → 左侧 **Buckets** → 应看到 `warehouse` 和 `tmp`，点进 `warehouse` 有 `test.txt`。

---

## 四、验收清单

- [ ] `kubectl -n minio get pod` 显示 `1/1 Running`
- [ ] `kubectl -n minio get pvc` 显示 `Bound`
- [ ] 浏览器能登录 `http://<节点IP>:30901`
- [ ] 控制台里能看到 `warehouse`、`tmp` 两个桶
- [ ] `warehouse` 里有 `test.txt`

五项全过，这一节就算完成，可以进教程 02。

---

## 五、用完要清理（可选）

```bash
kubectl delete namespace minio
```

注意：这会连 PVC 一起删，`/data` 里的对象全部丢失。下一节要复用 MinIO 的话**别删**。

---

## 附录 A：为什么镜像名是 `harbor:443/hub/...`

Docker 判断镜像名第一段是不是"仓库地址"的规则：**含 `.` 或 `:` 才算**，否则当成 Docker Hub 上的命名空间。

- 写 `harbor/hub/minio/minio` → 被解析成 `docker.io/harbor/hub/minio/minio`，推送/拉取必然失败
- 写 `harbor:443/hub/minio/minio` → 正确识别为你的 Harbor

所以这套环境里**所有镜像前缀一律写 `harbor:443`**，端口不能省。

## 附录 B：常见坑

1. **启动后 Pod 反复重建 / 密码报错**
   `MINIO_ROOT_PASSWORD` 至少 8 个字符，否则 MinIO 直接退出。

2. **PVC 一直 Pending**
   `kubectl get sc` 没有 `(default)`，或节点上 local-path 目录空间不足。看 `kubectl -n minio describe pvc minio-data` 的 Events。

3. **`mc:latest` 每次启动都重新拉镜像**
   `latest` 标签默认 `imagePullPolicy: Always`，每次都回 Harbor 校验一次。本环境 Harbor 可达所以能成功，只是慢几秒。要固定的话把镜像换成带日期 tag 的版本。

4. **`mc` 报 `manifest unknown`**
   mc 和 minio server 的版本号**不同步**。网上常见的 `mc:RELEASE.2024-06-13T22-53-53Z` 这个 tag 在 mc 仓库里不存在，别照抄；用 `mc:latest`。

5. **桶名不是随便起**
   桶名会写进 Iceberg 的 warehouse 路径。先定规范（如 `warehouse/<项目>/<层>`），后面再改要迁数据。

6. **单节点单盘没有冗余**
   节点磁盘坏了数据就没了。学习无所谓，生产按附录 E 走 Operator + 纠删码。

7. **不要在这个学习环境里上 MinIO Operator**
   Operator + Tenant 会额外拉起 operator / console 等 3~4 个 Pod，多占约 600Mi 内存。两个 worker 现在各 9.58 GiB 虽然扛得住，但学习目标是"看懂对象存储"，单 Deployment 已经完整展示了 Bucket / AccessKey / S3 协议三件事，Operator 只是多了运维层，反而挡住主线。想玩纠删码再看附录 E。

8. **命名空间用 `minio`，不是 `infra`**
   有些旧资料写 `-n infra`。本集群实际没有 `infra` 命名空间（`kubectl get ns` 可验证），照抄会报 `namespace "infra" not found`。本节所有命令统一用 `minio`。

## 附录 C：本次实操记录（2026-11-17）

供对照"跑对了长什么样"：

| 项 | 实际值 |
|---|---|
| 节点 | namespace `minio`，Pod 调度在 `xianchaonode2` |
| 存储 | PVC `minio-data` → `20Gi` / `Bound` / StorageClass `local-path` |
| 镜像 | `harbor:443/hub/minio/minio:RELEASE.2024-06-13T22-53-53Z` |
| 端口 | Service 类型 NodePort：API `30900`，控制台 `30901` |
| 桶 | `warehouse`、`tmp` |
| 验证对象 | `warehouse/test.txt`（12 字节） |
| 控制台 | `http://192.168.40.180:30901`，admin / minio12345 |

集群里若还残留一个 `Completed` 状态的 `mc-init`，那是早期手工建的客户端，`kubectl -n minio delete pod mc-init` 删掉即可，不影响 MinIO 本体。

## 附录 D：官方文档与排障入口

- 官方文档（K8S 部署）：https://min.io/docs/minio/kubernetes/upstream/index.html
- 排障：官方文档 Operations → Troubleshooting；Web 控制台（9001）能看集群健康度与告警事件
- 社区 issue 搜索（贴报错关键字）：https://github.com/minio/minio/issues
- 先看容器日志：`kubectl -n minio logs deploy/minio`

## 附录 E：进阶可选 —— 真正的多节点纠删码（本次未实施）

当前是单 Deployment 单盘，**没有冗余**。两个 worker 现在各 9.58 GiB 可分配内存，已经够跑一个小型 EC 集群。想真实体验"坏盘不丢数据"时，再切到 Operator 方案：

| 项目 | 现在（已实施） | 进阶（未实施） |
|---|---|---|
| 形态 | 单 Deployment 单盘 | Operator + Tenant：2 节点 × 2 盘 × 5Gi，EC:2 |
| 副本 | 1 | 2 Pod，分落 node1/node2 |
| 可用容量 | 20Gi（无冗余） | 4 盘 × 5Gi，EC:2 → 约 10Gi，允许坏 2 盘 |
| 内存 | requests 无 / 无 limit | 每 Pod requests 512Mi / limits 1Gi |

关键点只有两条：

- `podAntiAffinity: true` 是硬要求 —— 两个实例落同一节点等于没有冗余，且 local-path 的 PV 与节点绑定
- 纠删码池创建后**只能加 pool 扩容量，不能改盘数**；要调结构就删 Tenant 重建（数据丢，实验数据无妨）

切换前先拉 Operator 镜像：`crictl pull harbor:443/...minio/operator:v5.0.14`（约 60MB，需先按教程 00 同步进 Harbor）。

**注意**：本节是规划，不是操作步骤。没有实际执行过，跑之前请先自行验证镜像与 CRD 版本。
