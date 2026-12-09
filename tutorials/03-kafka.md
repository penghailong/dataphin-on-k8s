# 教程03：Kafka 消息队列（Strimzi）

> ⚠️ **本篇为存档**：Kafka 已于 2026-11-19 从本集群整体拆除（Strimzi CRD / RBAC / topic 全部清理），原因是主链路（SeaTunnel 批量入湖 + Trino 跑数）不需要消息队列，而三节点内存吃紧。**下面的内容仍可完整复现**，只是当前集群里没有 Kafka 在跑。镜像 `quay/strimzi/*` 仍保留在 Harbor。
>
> 本篇所有命令都在 master 节点 `192.168.40.180` 上执行，镜像全部来自自建 Harbor。
> **2026-11-18 重要变化**：Strimzi 已从 0.44（ZooKeeper 架构）升级为 1.3.1（KRaft 架构），本篇按 1.3.1 重写，原因见附录 A。

## 怎么读这篇文档

| 你看到的内容 | 含义 |
|---|---|
| `bash` 命令块 | 直接复制粘贴执行，按顺序从上到下 |
| 「期望输出」代码块 | 用来判断这步有没有成功，关键行对上即可 |
| 带【本环境】的段落 | 只对这套集群成立，换环境要改 |
| 文末附录 | 原理、坑、实操记录。**第一次做可以完全跳过** |

---

## 一、它是什么（30 秒）

Kafka 是高吞吐分布式消息队列，在这套数据栈里是实时数据的第一跳：业务库的 CDC 日志先进 Kafka，Flink 再消费。

在 K8S 上不手写 Kafka 的部署（太复杂），用 **Strimzi Operator**：写一个 `Kafka` 自定义资源声明"我要一个 1 节点集群"，operator 负责拉起和运维。

两个 30 秒概念：

- **KRaft**：Kafka 4.x 起去掉 ZooKeeper 的新架构，元数据由 broker 自己存。本篇用的 Strimzi 1.3.1 **只有 KRaft 一种模式**，所以整篇看不到任何 ZooKeeper。
- **KafkaNodePool**：KRaft 时代节点分两种角色——`controller`（管元数据）和 `broker`（存消息）。学习版把两个角色合在一个节点上（`roles: [controller, broker]`），生产上分开。

## 二、动手前确认三件事

```bash
kubectl get nodes -o wide
kubectl get sc
```

期望看到 3 个节点 `Ready`、StorageClass 有 `local-path (default)`。

再确认两个镜像已经进 Harbor（**没有就先去手动拉，别往下走**）：

```bash
for r in "operator" "kafka"; do
  curl -sk -u admin:Harbor12345 \
    "https://192.168.40.132/api/v2.0/projects/quay/repositories/strimzi%252F$r/artifacts?page_size=10&with_tag=true" \
    | grep -o '"name":"[^"]*"'
done
```

期望输出里有这两行（其他行忽略）：

```
"name":"1.3.1"
"name":"1.3.1-kafka-4.3.2"
```

需要手动拉取并推送的两条：

```bash
docker pull quay.io/strimzi/operator:1.3.1
docker tag  quay.io/strimzi/operator:1.3.1        harbor:443/quay/strimzi/operator:1.3.1
docker push harbor:443/quay/strimzi/operator:1.3.1

docker pull quay.io/strimzi/kafka:1.3.1-kafka-4.3.2
docker tag  quay.io/strimzi/kafka:1.3.1-kafka-4.3.2  harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2
docker push harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2
```

【本环境】Harbor 里还有旧版 `strimzi/operator:0.44.0` 和 `strimzi/kafka:0.44.0-kafka-3.8.0`，本篇**不再使用**，只是还没删。客户端命令行工具也换用上面的 `1.3.1-kafka-4.3.2` 镜像（里面自带 `kafka-console-producer.sh` 等全部脚本）。

---

## 三、操作步骤

### Step 1 建命名空间

```bash
kubectl create ns kafka
```

期望输出：`namespace/kafka created`。

### Step 2 下载安装清单并替换镜像地址

```bash
curl -sL "https://strimzi.io/install/latest?namespace=kafka" -o /tmp/strimzi-install.yaml
sed -i 's|quay.io/strimzi/|harbor:443/quay/strimzi/|g' /tmp/strimzi-install.yaml
grep -c "quay.io/strimzi" /tmp/strimzi-install.yaml
kubectl apply -f /tmp/strimzi-install.yaml
```

期望：`grep -c` 输出 `0`（替换干净）；apply 输出一长串 `clusterrole ... created` / `deployment.apps/strimzi-cluster-operator created` / `customresourcedefinition ... created`。

两个说明：

- 【本环境】`strimzi.io/install/latest` 今天解析到的是 **1.3.1**。这条 URL 没有版本锚点，过几个月再装可能又是新版本，到时候 CR 字段可能又变——附录 A 记了这个坑。
- **10 个 CRD 里可能有 1 个装不上**（`kafkausers`，报 `Forbidden: ... rule cost ... exceeds budget`）。这是 K8S 1.25 对新式校验规则的成本预算限制，**不影响本篇任何步骤**，忽略即可。其余 9 个 CRD 必须全部 `created`。

### Step 3 等 operator 就绪

```bash
kubectl -n kafka wait --for=condition=Ready pod -l name=strimzi-cluster-operator --timeout=180s
kubectl -n kafka get pods
```

期望输出：

```
pod/strimzi-cluster-operator-xxxxxxxx  condition met
NAME                                       READY   STATUS    RESTARTS   AGE
strimzi-cluster-operator-xxxxxxxxxx-xxxxx  1/1     Running   0          30s
```

只有 1 个 Pod、`1/1 Running`。出现 `ImagePullBackOff` 说明镜像没推进 Harbor 或替换没做干净，回 Step 2 检查。

### Step 4 写 Kafka 集群清单（KRaft）

```bash
cat > /tmp/kafka-cr.yaml <<'YAML'
apiVersion: kafka.strimzi.io/v1
kind: KafkaNodePool
metadata:
  name: combined
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster     # 必须和下面 Kafka CR 的名字一致，operator 靠它认亲
spec:
  replicas: 1
  roles: [controller, broker]          # 学习版：controller 和 broker 合一
  resources:
    requests: {cpu: 500m, memory: 1Gi}
    limits:   {memory: 2Gi}
  storage:
    type: persistent-claim
    size: 20Gi
    deleteClaim: true
---
apiVersion: kafka.strimzi.io/v1
kind: Kafka
metadata:
  name: my-cluster
  namespace: kafka
spec:
  kafka:
    version: "4.3.2"                   # 决定 operator 用哪个 kafka 镜像 tag
    metadataVersion: "4.3"             # 必须带引号！见附录 B 第 1 条
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
    config:
      offsets.topic.replication.factor: 1
      transaction.state.log.replication.factor: 1
      transaction.state.log.min.isr: 1
      default.replication.factor: 1
      min.insync.replicas: 1
  entityOperator:
    topicOperator: {}
YAML
kubectl apply -f /tmp/kafka-cr.yaml
```

期望输出：

```
kafkanodepool.kafka.strimzi.io/combined created
kafka.kafka.strimzi.io/my-cluster created
```

和旧版教程的三个区别，都是 1.3.1 的 KRaft 带来的：

1. **没有 `zookeeper` 字段了**——KRaft 架构元数据由 controller 角色自己存；
2. **`replicas` / `storage` / `resources` 搬进了 KafkaNodePool**——Kafka CR 里再写会被拒（`unknown field "spec.kafka.replicas"`）；
3. **`metadataVersion: "4.3"` 必须带引号**——YAML 会把裸的 `4.3` 解析成数字，而 CRD 要求字符串。

### Step 5 等整个集群 Ready

```bash
kubectl -n kafka wait kafka/my-cluster --for=condition=Ready --timeout=600s
kubectl -n kafka get pods
```

期望输出（三行，全部 Running）：

```
kafka.kafka.strimzi.io/my-cluster condition met
NAME                             READY   STATUS    RESTARTS   AGE
my-cluster-combined-0            1/1     Running   0          4m
my-cluster-entity-operator-xxx   1/1     Running   0          4m
strimzi-cluster-operator-xxx     1/1     Running   0          10m
```

Pod 名是 `my-cluster-combined-0`：`<集群名>-<NodePool名>-<序号>`，和旧版 `my-cluster-kafka-0` 不一样，这是 KRaft 节点池的命名方式。整个 Ready 过程约 3~5 分钟（拉镜像 + 初始化）。

### Step 6 建 Topic

```bash
cat > /tmp/topic-cr.yaml <<'YAML'
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: my-topic
  namespace: kafka
  labels:
    strimzi.io/cluster: my-cluster
spec:
  partitions: 3
  replicas: 1                 # 这是“副本因子”，不是节点数；单节点只能是 1
YAML
kubectl apply -f /tmp/topic-cr.yaml
kubectl -n kafka get kafkatopics
```

期望输出：

```
kafkatopic.kafka.strimzi.io/my-topic created
NAME       CLUSTER      PARTITIONS   REPLICATION FACTOR   READY
my-topic   my-cluster   3            1                    True
```

`READY` 变 `True` 才算建好（topicOperator 负责真正在 broker 上创建）。

### Step 7 发消息、收消息

开**两个终端**，都用 master 节点。

终端 1 —— 生产者（交互式，每敲一行回车就是发一条消息）：

```bash
kubectl run kafka-producer -it --rm -n kafka \
  --image=harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2 -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092 \
  --topic my-topic
```

终端 2 —— 消费者：

```bash
kubectl run kafka-consumer -it --rm -n kafka \
  --image=harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2 -- \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092 \
  --topic my-topic --from-beginning --group g1
```

验证：终端 1 里输入 `hello kafka` 回车，**几秒内终端 2 原样打出** `hello kafka`，链路就通了。

【本环境】镜像里脚本在 `/opt/kafka/bin/` 下，命令里要写全路径。`--rm` 会在退出时自动删 Pod；如果卡在 "If you don't see a command prompt" 不出提示符，直接照常输入消息即可，输出回显正常。

不想开两个终端的话，用一次性 Pod 的两步法（和教程 01 的 mc 一个套路）：

```bash
kubectl -n kafka run kmsg --restart=Never \
  --image=harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2 --command -- /bin/sh -c \
  "echo 'hello kafka' | /opt/kafka/bin/kafka-console-producer.sh \
     --bootstrap-server my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092 \
     --topic my-topic"
kubectl -n kafka wait --for=jsonpath='{.status.phase}'=Succeeded pod/kmsg --timeout=90s
kubectl -n kafka logs kmsg
kubectl -n kafka delete pod kmsg
```

### Step 8 看消费组积压

```bash
kubectl -n kafka run kgrp --rm -it -n kafka \
  --image=harbor:443/quay/strimzi/kafka:1.3.1-kafka-4.3.2 -- \
  /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092 \
  --describe --group g1
```

期望看到 `g1` 在 3 个分区上的 `CURRENT-OFFSET / LAG`，LAG 全是 0 表示消费完了。

---

## 四、验收清单

```bash
kubectl -n kafka get kafka,kafkanodepool,kafkatopic,pods,pvc
```

逐项打勾：

- [ ] `kafka/my-cluster` 的 `READY` 是 `True`
- [ ] `kafkanodepool/combined` 存在，`REPLICAS` 1
- [ ] `kafkatopic/my-topic` 的 `READY` 是 `True`
- [ ] `my-cluster-combined-0` 和 `my-cluster-entity-operator-xxx` 都 `1/1 Running`
- [ ] PVC `data-combined-0` 是 `Bound`，20Gi
- [ ] Step 7 消费者收到了生产者的消息
- [ ] Step 8 LAG 全为 0

---

## 五、用完要清理（可选）

```bash
kubectl -n kafka delete kafka/my-cluster kafkanodepool/combined kafkatopic/my-topic
kubectl -n kafka delete pvc data-combined-0 --ignore-not-found
kubectl delete ns kafka
kubectl delete -f /tmp/strimzi-install.yaml      # operator 和 9 个 CRD
```

注意顺序：**先删 Kafka CR 等资源，再删 operator**。反过来删的话 operator 消失后 Kafka Pod 会变成没人管的孤儿，还要手动清。`deleteClaim: true` 只在删除 Kafka CR 时自动删 PVC，手动删 PVC 兜底一下更保险。

---

## 附录 A：为什么从 0.44（ZooKeeper）换成 1.3.1（KRaft）

写本篇时踩到的真实时间线：

1. 2026-11-13 做 Harbor 镜像清单时，`strimzi.io/install/latest` 解析到 0.44.0，于是把 `operator:0.44.0` 和 `kafka:0.44.0-kafka-3.8.0` 收进了 Harbor，当时 README 里就预警过「install/latest 没有版本锚点，下个月可能是 0.49.0」。
2. 2026-11-18 正式学习时，同一 URL 已经解析到 **1.3.1**：KRaft-only、`Kafka` CR 大改、镜像也合并成了单 operator 镜像。旧的 0.44 镜像还在 Harbor 里，但配套的 0.44 安装清单已经拿不到了（GitHub release 本网络不可达，strimzi.io 只服务 latest，华为镜像站也没有）。
3. 所以与其硬凑旧版本，不如跟着 1.3.1 走：2026 年 ZooKeeper 模式已被 Kafka 4.x 淘汰，学 KRaft 才是学现在的东西。

KRaft 30 秒版：Kafka 旧架构里元数据（哪些 topic、哪些分区）存在 ZooKeeper 里，所以要额外维护一套 ZK 集群；KRaft 把这部分内化到 broker 自己（Raft 协议选举 controller），部署从"Kafka + ZK 两套"变成"一套"。

## 附录 B：常见坑

1. **`metadataVersion: "4.3"` 必须带引号**
   不带引号 YAML 解析成数字，报 `must be of type string: "number"`。同理 `version: "4.3.2"` 虽然裸写不会变成数字，但统一带引号。

2. **`replicas`/`storage`/`resources` 搬家了**
   在 `Kafka.spec.kafka` 里写这三个字段会报 `unknown field`。KRaft 时代它们属于 **KafkaNodePool**。这是新版报错里最让人懵的一条。

3. **`kafkausers` CRD 装不上是 K8S 1.25 的锅**
   报错关键词 `Forbidden: ... estimated rule cost ... exceeds budget`。Strimzi 1.3.1 的 CRD 用了很重的 CEL 校验规则，1.25 的成本预算扛不住。不影响本篇；真要用 KafkaUser（SASL/ACL）时再处理。

4. **客户端镜像 tag 要和 broker 版本对齐**
   客户端用 `1.3.1-kafka-4.3.2`。Harbor 里那个 `0.44.0-kafka-3.8.0` 是 Kafka 3.8 的客户端，连 4.3 的 broker 虽然大多兼容，但没必要混版本。

5. **Pod 名变了**
   旧版是 `my-cluster-kafka-0`，KRaft 节点池模式下是 `my-cluster-combined-0`（`<集群名>-<NodePool名>-<序号>`）。看日志、exec 时别找错 Pod。

6. **KafkaTopic 的 `replicas: 1` 是副本因子**
   和 KafkaNodePool 的 `replicas: 1`（节点数）不是一个东西。单节点集群副本因子只能 ≤1，配 3 会一直 `READY: False`。

7. **跨命名空间访问写全称**
   后面 Flink/SeaTunnel 连 Kafka 时是 `my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092`，短写 `my-cluster-kafka-bootstrap:9092` 只在同命名空间内有效。

8. **一键归零**
   学习环境想彻底重来：按「五、清理」的顺序执行，然后从 Step 1 开始即可，PVC 数据全灭是预期行为。

## 附录 C：本次实操记录（2026-11-18）

| 项目 | 实测值 |
|---|---|
| 安装清单来源 | `https://strimzi.io/install/latest?namespace=kafka`（985KB，当天=1.3.1） |
| 镜像替换 | `sed s/quay.io\/strimzi/→harbor:443\/quay\/strimzi/`，替换后 quay.io 残留 0 |
| CRD | 10 个装上 9 个；`kafkausers` 被 K8S 1.25 拒（cost budget），不影响本篇 |
| CR 服务端校验 | `KafkaNodePool(combined)` + `Kafka(my-cluster, version 4.3.2, metadataVersion "4.3")` 均通过 server dry-run |
| 待部署 | 集群侧部署由学习者执行（Step 1~8），operator:1.3.1 与 kafka:1.3.1-kafka-4.3.2 需先入库 |
| 资源规格 | NodePool requests 500m/1Gi，limits 2Gi；storage 20Gi local-path |

## 附录 D：官方文档与排障入口

- Strimzi 部署文档：https://strimzi.io/documentation/
- Kafka CR 参考（1.x 已按 KRaft 重写）：https://strimzi.io/docs/operators/latest/full/overview.html#type-Kafka-reference
- KRaft 官方介绍：https://kafka.apache.org/documentation/#kraft
- 排障三连：

```bash
kubectl -n kafka get kafka my-cluster -o yaml | grep -A10 status    # 看集群 conditions
kubectl -n kafka logs deploy/strimzi-cluster-operator --tail=50     # operator 决策日志
kubectl -n kafka describe pod my-cluster-combined-0                 # broker 起不来先看 Events
```
