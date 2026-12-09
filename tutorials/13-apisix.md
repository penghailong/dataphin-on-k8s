# 教程13：APISIX 数据 API 网关

> 前置条件：教程 01~12 已完成（本教程的可选"真实后端"演示会用到教程 08 的 Trino）。
> 本教程链路：**客户端 → APISIX NodePort(31900) → Route(key-auth + limit-count + proxy-rewrite) → 上游（nginx 演示服务 / Trino 真实服务）**；管理面：**运维 → Admin API NodePort(31901，X-API-KEY) → etcd 配置中心**。
> 全部命令在 `192.168.40.180`（master）上执行，均已实测通过（2026-12-03）。所有镜像走内网 Harbor，**未直连外网 registry**。

## 一、学习目标

1. 理解 APISIX 的定位：数据栈的**统一服务出口**（OneService），以及它与 Nginx/Ingress 的分工；
2. 用 Helm（chart `apisix-3.1.0`）安装 APISIX 3.8.0，**三处镜像全部改走 Harbor**（主镜像 / 内置 etcd / init 容器 busybox）；
3. 掌握 chart 3.x 的两个关键结构：**Admin 配置在 `apisix.admin` 下**（不是顶层 `admin`）、**Admin 默认只放行 127.0.0.1**（NodePort 必须放开）；
4. 用 Admin API 发布 **Consumer（API Key）+ Route（key-auth + limit-count + proxy-rewrite）**，实测 **200 / 401 / 429** 三种状态码；
5. 实测**插件执行顺序**：鉴权（key-auth）先于限流（limit-count）——配额耗尽后，无 Key 请求仍返回 401 而不是 429；
6. 把网关接到**真实数据服务**（APISIX → 集群内 Trino `/v1/info`），验证"网关后挂真服务"的链路；
7. 掌握本环境 9 个高频坑（bitnami 镜像校验、公开默认 Key 被拒、etcd latest 的 pullPolicy、Admin 头 vs 调用方头等）。

## 二、APISIX 是什么：一句话定位

APISIX 是**高性能 API 网关**，基于 OpenResty（Nginx + LuaJIT）。在类 Dataphin 方案里，它是"OneService 统一服务出口"：BI 系统和业务应用不直接连 Doris/Kyuubi/Trino，而是调网关发布的标准 REST API——网关统一做**鉴权（API Key）、限流、审计、灰度、监控**。数据出口"只有一扇门、一把锁"，安全和口径才可控。

三个关键定位，用后端类比翻译：

- **动态配置**：路由、插件、上游全存在 etcd 里，改配置**不用 reload Nginx**，毫秒级生效。类比：把 Nginx 的 `nginx.conf` 换成一套可热更新的配置中心；
- **插件即能力**：鉴权、限流、日志、灰度、Prometheus 指标都是可插拔插件，一条 Route 上按需挂载。类比：Spring Cloud Gateway 的 GlobalFilter / GatewayFilter，但有 80+ 现成的；
- **数据面/控制面分离**：网关进程（数据面）只读 etcd 配置，运维通过 Admin API（控制面）写配置。类比：Envoy 的 xDS 控制面，Admin API 就是那个控制面入口。

在大栈中的位置：教程 08~11 让分析师能直接查 Trino/Kyuubi/Doris，**但"谁能查、查多快、查了多少"没有任何管控**。APISIX 补上这一层——所有对外数据 API 从它过，鉴权、限流、审计一把抓。它不存数据、不跑计算，只做流量的"门卫"。

## 三、核心概念

| 概念 | 一句话解释 | 后端类比 |
|---|---|---|
| Route | 一条路由 = URL 匹配规则 + 上游地址 + 插件组合，网关的最小发布单元 | 一条 `@RequestMapping` + 这组拦截器的组合 |
| Upstream | 上游服务地址（Trino HTTP、自研查询服务、Doris FE HTTP 等） | 被代理的目标服务地址（服务发现后的实例列表） |
| Consumer | 调用方身份，挂 key-auth 的 Key、限流配额等 | 一个带 API Key 的调用账号 |
| Plugin | 增值能力即插件：key-auth 鉴权、limit-count 限流、prometheus 监控 | Filter / 中间件 |
| Admin API | 控制面 REST 接口，写路由/Consumer/插件配置（需 `X-API-KEY`） | 配置中心的写接口 |
| etcd | APISIX 的配置存储（路由、插件、上游都在这里） | 配置中心（ZooKeeper/Nacos 的角色） |
| key-auth | 鉴权插件：校验调用方 `apikey` 头对应的 Consumer | 网关级 API Key 校验 |
| limit-count | 限流插件：时间窗内允许 N 次，超出返回 429 | 令牌桶/固定窗口限流 |

**APISIX 与 Ingress-Nginx 的分工**（同一个集群里两者常共存）：

| | Ingress-Nginx | APISIX |
|---|---|---|
| 定位 | K8S 七层入口（域名/路径 → Service） | API 网关（业务级鉴权/限流/审计） |
| 配置来源 | Ingress 资源（K8S 原生） | Admin API / CRD（动态，不 reload） |
| 鉴权/限流 | 弱（靠 annotation） | 强（80+ 插件，按 Route/Consumer 粒度） |
| 典型用户 | 平台运维管集群入口 | 数据平台管 API 契约 |

> 一句话：**Ingress 管"进集群"，APISIX 管"谁能调哪个数据 API、调多快"**。生产常见组合是 Ingress/LB → APISIX → 后端服务。

## 四、版本矩阵（本环境实测组合）

| 组件 | 版本 | 说明 |
|---|---|---|
| Kubernetes | v1.25.0 | 3 节点 amd64，containerd 1.6.33 |
| APISIX Helm chart | **3.1.0** | chart appVersion 是 3.21.0，**必须显式钉 `image.tag=3.8.0-debian`** |
| APISIX | **3.8.0** | 镜像 `harbor:443/hub/apache/apisix:3.8.0-debian`（Harbor 已就位） |
| 内置 etcd | **3.5.18** | 镜像 `harbor:443/hub/bitnami/etcd:latest`（Harbor 只有 latest tag） |
| init 容器 busybox | **1.36** | 镜像 `harbor:443/hub/library/busybox:1.36` |
| 演示后端 | nginx:alpine | `harbor:443/hub/library/nginx:alpine` |
| 真实后端（可选） | Trino 435 | 教程 08 部署，集群内 `trino.trino.svc.cluster.local:8080` |
| 网关入口 | NodePort **31900** | `http://192.168.40.180:31900`（容器 9080） |
| 管理入口 | NodePort **31901** | `http://192.168.40.180:31901`（容器 9180） |
| Admin Key | `a1b2c3d4e5f60718293a4b5c6d7e8f90` | 教程用固定值便于复现（生产用 Secret） |

> **为什么必须钉 tag**：chart 3.1.0 的 `image.tag` 默认 `3.21.0-ubuntu`，Harbor 里只入了 `3.8.0-debian`——不钉会 `ErrImagePull`。

## 五、Step 0：前置检查

```bash
# 1. Harbor 里 APISIX 镜像在位（3.8.0-debian）
curl -sk -u admin:Harbor12345 \
  'https://harbor:443/api/v2.0/projects/hub/repositories/apache%252Fapisix/artifacts?page_size=10' \
  | grep -o '"name":"[^"]*"'
# 实测： "name":"3.8.0-debian"

# 2. Harbor 里 etcd 镜像在位（只有 latest）
curl -sk -u admin:Harbor12345 \
  'https://harbor:443/api/v2.0/projects/hub/repositories/bitnami%252Fetcd/artifacts?page_size=10' \
  | grep -o '"name":"[^"]*"'
# 实测： "name":"latest"

# 3. 确认 31900 / 31901 未被占用（本环境已占用 30432/30818/30880/30930/31345/30745 等）
kubectl get svc -A -o jsonpath='{range .items[*]}{range .spec.ports[*]}{.nodePort}{"\n"}{end}{end}' \
  | grep -E '^(31900|31901)$' && echo "冲突！" || echo "31900/31901 空闲"

# 4. chart 源可达（charts.apiseven.com 会 301 跳到 apache.github.io，可跟随）
helm repo add apisix https://charts.apiseven.com
helm repo update apisix
helm search repo apisix/apisix --versions | head -3
# 实测：apisix/apisix 3.1.0 / 3.0.0 / 2.19.0 ...（本教程用 3.1.0）

# 5. worker 内存水位（APISIX 很轻，~200Mi）
kubectl top nodes
```

## 六、Step 1：拉 chart 并渲染反查镜像（关键）

chart 的**默认镜像全部不在 Harbor**：主镜像 `apache/apisix:3.21.0-ubuntu`、内置 etcd `bitnamilegacy/etcd:latest`（我们没有该仓库）、init 容器 `busybox:1.28`。安装前先用 `helm template` 反查，避免装完才发现拉不到：

```bash
mkdir -p /opt/charts/apisix
cd /opt/charts/apisix
helm pull apisix/apisix --version 3.1.0
tar xzf apisix-3.1.0.tgz

# 渲染反查镜像字符串（先不安装）
helm template apisix /opt/charts/apisix/apisix-3.1.0.tgz -n apisix \
  --set image.repository=harbor:443/hub/apache/apisix --set image.tag=3.8.0-debian \
  --set etcd.image.registry=harbor:443 --set etcd.image.repository=hub/bitnami/etcd \
  --set etcd.image.tag=latest --set etcd.image.pullPolicy=IfNotPresent \
  --set etcd.global.security.allowInsecureImages=true \
  --set initContainer.image=harbor:443/hub/library/busybox --set initContainer.tag=1.36 \
  2>&1 | grep -E 'image:|imagePullPolicy' | sort -u
# 实测（三处镜像全部命中 Harbor）：
#   image: "harbor:443/hub/apache/apisix:3.8.0-debian"
#   image: harbor:443/hub/bitnami/etcd:latest
#   image: harbor:443/hub/library/busybox:1.36
#   imagePullPolicy: IfNotPresent（三处均为 IfNotPresent）
```

> 注意两个子坑：① 内置 etcd 是 bitnami 子 chart，**只加 `allowInsecureImages=true` 才能用非标准镜像**（否则 `helm template` 直接报 `Original containers have been substituted...`，见附录 A 坑 2）；② etcd tag 是 `latest`，K8S 对 latest **默认 `imagePullPolicy: Always`**，必须显式钉 `IfNotPresent`（附录 A 坑 3）。

## 七、Step 2：安装 APISIX（values 文件）

参数多且含列表（`ipList`），用 values 文件比一长串 `--set` 可靠：

```bash
mkdir -p /root/apisix-values
cat > /root/apisix-values/values.yaml <<'EOF'
# 主镜像（chart 默认 3.21.0-ubuntu，Harbor 只有 3.8.0-debian）
image:
  repository: harbor:443/hub/apache/apisix
  tag: 3.8.0-debian
  pullPolicy: IfNotPresent

replicaCount: 1

# 网关入口：NodePort 31900 -> 容器 9080
service:
  type: NodePort
  http:
    enabled: true
    servicePort: 80
    containerPort: 9080
    nodePort: 31900
  tls:
    enabled: false

# Admin API：chart 3.x 在 apisix.admin 下（不是顶层 admin！）
apisix:
  admin:
    enabled: true
    enable_admin_ui: true
    type: NodePort
    servicePort: 9180
    port: 9180
    nodePort: 31901
    # 默认只放行 127.0.0.1/24；NodePort 外部访问必须放开
    allow:
      ipList:
        - 0.0.0.0/0
    # 固定 Admin Key（留空则 chart 随机生成到 Secret apisix-admin-credentials）
    credentials:
      admin: "a1b2c3d4e5f60718293a4b5c6d7e8f90"
      viewer: "9f8e7d6c5b4a39281706f5e4d3c2b1a0"

# 内置 etcd（bitnamilegacy/etcd，Harbor 只有 latest）
etcd:
  enabled: true
  image:
    registry: harbor:443
    repository: hub/bitnami/etcd
    tag: latest
    # latest tag 默认 Always，钉死 IfNotPresent 避免每次重启回源
    pullPolicy: IfNotPresent
  # bitnami 子 chart 对非标准镜像有校验，必须放行
  global:
    security:
      allowInsecureImages: true

# wait-etcd init 容器（chart 默认 busybox:1.28，Harbor 只有 1.36）
initContainer:
  image: harbor:443/hub/library/busybox
  tag: "1.36"
EOF
```

逐项解释（为什么这么写）：

| 配置 | 值 | 原因（实测） |
|---|---|---|
| `image.repository/tag` | `harbor:443/hub/apache/apisix:3.8.0-debian` | chart 默认 3.21.0-ubuntu 在 Harbor 没有，必须钉 |
| `service.http.nodePort` | `31900` | gateway Service 暴露到宿主机；容器端口 9080 |
| `apisix.admin.type` | `NodePort` | **chart 3.x 的 Admin 在 `apisix.admin` 下**，顶层 `admin.type` 是无效键（原稿写法在 3.x 失效，附录 A 坑 1） |
| `apisix.admin.allow.ipList` | `0.0.0.0/0` | 默认 `127.0.0.1/24`，NodePort 从集群外访问 Admin API 会被拒（附录 A 坑 4） |
| `apisix.admin.credentials.admin/viewer` | 显式 32 位 hex | chart 会**拒绝公开默认 Key**（`edd1c9f...`/`4054f7...`）；显式设值可复现，生产用 `secretName` |
| `etcd.image.*` | `harbor:443/hub/bitnami/etcd:latest` | 默认 `bitnamilegacy/etcd` 该仓库我们没有 |
| `etcd.image.pullPolicy` | `IfNotPresent` | latest tag 默认 Always，每次重启回源拉取（附录 A 坑 3） |
| `etcd.global.security.allowInsecureImages` | `true` | bitnami 子 chart 镜像校验，非标准镜像不放行会渲染失败 |
| `initContainer.image/tag` | `harbor:443/hub/library/busybox:1.36` | 默认 `busybox:1.28` 在 Harbor 没有 |

安装：

```bash
kubectl create namespace apisix

helm install apisix /opt/charts/apisix/apisix-3.1.0.tgz -n apisix \
  -f /root/apisix-values/values.yaml

kubectl -n apisix get pods
# apisix-6df8457b5c-rlbl6   1/1  Running   0  4m   ← 网关数据面
# apisix-etcd-0             1/1  Running   0  4m   ← 内置 etcd（默认 3 副本）
# apisix-etcd-1             1/1  Running   0  4m
# apisix-etcd-2             1/1  Running   0  4m

kubectl -n apisix get svc
# apisix-admin     NodePort   9180:31901/TCP   ← 管理口
# apisix-gateway   NodePort   80:31900/TCP     ← 网关入口
# apisix-control   ClusterIP  9090/TCP
# apisix-etcd      ClusterIP  2379/TCP,2380/TCP
```

> 首次拉镜像约 1~2 分钟。稳态资源很轻：**apisix ~148Mi、每个 etcd ~16Mi，合计约 200Mi**（`kubectl -n apisix top pods`）。etcd 默认 3 副本是 bitnami 的 HA 默认值，学习环境可在 values 加 `etcd.replicaCount: 1` 再省一半内存。

## 八、Step 3：验证网关与 Admin API

先确认网关在跑、Admin API 鉴权生效。**Admin API 用 `X-API-KEY` 头**（不是调用方的 `apikey`）：

```bash
AK=a1b2c3d4e5f60718293a4b5c6d7e8f90

# 无 Key 访问 Admin API -> 401
curl -s -o /dev/null -w '%{http_code}\n' http://192.168.40.180:31901/apisix/admin/routes
# 实测：401

# 带 Key -> 200，返回空路由列表
curl -s -H "X-API-KEY: $AK" http://192.168.40.180:31901/apisix/admin/routes
# 实测：{"list":[],"total":0}

# 此时网关还没有任何路由，访问根路径返回 APISIX 默认 404
curl -s http://192.168.40.180:31900/
# 实测：{"error_msg":"404 Route Not Found"}
```

> **Admin Key 怎么拿**：本教程在 values 里显式设了 `apisix.admin.credentials.admin`，它会被内联进 ConfigMap（`kubectl -n apisix get cm apisix -o yaml | grep -A1 '"admin"'`）。**若留空**，chart 会随机生成并存到 **Secret `apisix-admin-credentials`**：
> `kubectl -n apisix get secret apisix-admin-credentials -o jsonpath='{.data.admin}' | base64 -d`

## 九、Step 4：发布 Consumer + Route

先起一个演示后端（当"数据服务"），再发一条带鉴权+限流的 Route：

```bash
# 演示后端：nginx（欢迎页足够验证网关能力；接真实服务的做法见 Step 6）
kubectl -n apisix run nginx-demo --image=harbor:443/hub/library/nginx:alpine --port=80
kubectl -n apisix expose pod nginx-demo --port=80
# service/nginx-demo created，集群内地址 nginx-demo.apisix.svc.cluster.local:80
```

**1) 发 Key 给调用方（Consumer）**：

```bash
curl -s -X PUT http://192.168.40.180:31901/apisix/admin/consumers/user_bi \
  -H "X-API-KEY: $AK" -H 'Content-Type: application/json' -d '{
    "username": "user_bi",
    "plugins": { "key-auth": { "key": "bi-key-2026" } }
  }'
# 实测：HTTP 201，value.plugins.key-auth.key = bi-key-2026
```

**2) 发布路由（key-auth + limit-count + proxy-rewrite）**：

```bash
curl -s -X PUT http://192.168.40.180:31901/apisix/admin/routes/1 \
  -H "X-API-KEY: $AK" -H 'Content-Type: application/json' -d '{
    "name": "orders-api",
    "uri": "/api/orders",
    "plugins": {
      "key-auth": {},
      "limit-count": { "count": 10, "time_window": 60, "rejected_code": 429 },
      "proxy-rewrite": { "uri": "/" }
    },
    "upstream": { "type": "roundrobin",
      "nodes": { "nginx-demo.apisix.svc.cluster.local:80": 1 } }
  }'
# 实测：HTTP 201
```

三个插件的作用：

| 插件 | 配置 | 作用 |
|---|---|---|
| `key-auth` | `{}` | 校验调用方 `apikey` 头对应哪个 Consumer；无/错 Key → 401 |
| `limit-count` | `count=10, time_window=60, rejected_code=429` | 60 秒窗口内允许 10 次，第 11 次 → 429 |
| `proxy-rewrite` | `uri=/` | 把外部 `/api/orders` 改写成上游的 `/`（对外一个 API、对内一个路径） |

> `limit-count` 默认 `key_type=var, key=remote_addr`——**按客户端 IP 计数**。若多个调用方共享出口 IP 会互相挤占配额；生产按契约改成 `key_type=consumer_name` 按 Consumer 隔离。
> **插件不用手写顺序**：APISIX 按内置优先级执行，`key-auth`(2500) 高于 `limit-count`(1002)，所以鉴权天然在限流之前（Step 5 有实测验证）。

## 十、Step 5：调用验证（200 / 401 / 429 + 插件顺序）

```bash
GW=http://192.168.40.180:31900/api/orders

# 1) 无 Key -> 401（被 key-auth 拦下）
for i in 1 2 3; do curl -s -o /dev/null -w '%{http_code} ' $GW; done; echo
# 实测：401 401 401

# 2) 带 Key -> 200，返回 nginx 欢迎页（proxy-rewrite 生效）
curl -s $GW -H 'apikey: bi-key-2026' | grep -o '<title>[^<]*</title>'
# 实测：<title>Welcome to nginx!</title>

# 3) 错 Key -> 401
curl -s -o /dev/null -w '%{http_code}\n' $GW -H 'apikey: wrong-key'
# 实测：401

# 4) 限流：等窗口重置后，干净地连打 11 次（带正确 Key）
sleep 62
seq 1 11 | while read i; do
  code=$(curl -s -o /dev/null -w '%{http_code}' $GW -H 'apikey: bi-key-2026'); printf '%s:%s ' $i $code
done; echo
# 实测：1:200 2:200 ... 10:200 11:429    ← 前 10 次 200，第 11 次 429

# 5) 429 的限流响应头
curl -s -D - -o /dev/null $GW -H 'apikey: bi-key-2026' | grep -iE 'HTTP/|x-ratelimit'
# 实测：
#   HTTP/1.1 429 Too Many Requests
#   X-RateLimit-Limit: 10
#   X-RateLimit-Remaining: 0
#   X-RateLimit-Reset: 60
```

**插件顺序实测**（在配额已耗尽时做）：

```bash
# 此刻窗口内配额已用完（带 Key 是 429）
curl -s -o /dev/null -w '%{http_code}\n' $GW                       # 无 Key
# 实测：401  ← 若限流先于鉴权，这里会是 429；返回 401 证明 key-auth 先执行
curl -s -o /dev/null -w '%{http_code}\n' $GW -H 'apikey: bi-key-2026'
# 实测：429
```

结论：**鉴权在限流之前**。这样"未通过鉴权的请求不消耗配额"，避免恶意/错误请求把合法配额刷光——这是生产发布的正确顺序（附录 A 坑 6）。

## 十一、Step 6：接真实数据服务（APISIX → Trino，实测）

nginx 只证明"网关能力"。真实场景是网关后挂**数据服务**。用教程 08 的 Trino 作后端，发一条只读路由把 Trino 的 `/v1/info` 暴露成受鉴权保护的数据 API：

```bash
# route 2：/api/trino/info -> Trino 集群内 Service 的 /v1/info
curl -s -X PUT http://192.168.40.180:31901/apisix/admin/routes/2 \
  -H "X-API-KEY: $AK" -H 'Content-Type: application/json' -d '{
    "name": "trino-info-api",
    "uri": "/api/trino/info",
    "plugins": { "key-auth": {}, "proxy-rewrite": { "uri": "/v1/info" } },
    "upstream": { "type": "roundrobin",
      "nodes": { "trino.trino.svc.cluster.local:8080": 1 } }
  }'
# 实测：HTTP 201

# 调用（等约 1~2s 配置同步到 etcd 后）
curl -s http://192.168.40.180:31900/api/trino/info -H 'apikey: bi-key-2026'
# 实测：{"nodeVersion":{"version":"435"},"environment":"production","coordinator":true,"starting":false,"uptime":"2.97h"}
```

这条链路的真正含义：**客户端只能经网关 + Key 访问 Trino，且网关可根据需要继续叠加限流/审计/灰度**。生产上把上游换成"自研查询服务"或 Doris FE 的 HTTP 接口即可，**不要把数据库裸 IP 写进 Route**（附录 A 坑 7）。

| 上游类型 | upstream.nodes 写法（集群内） | 备注 |
|---|---|---|
| 自研查询服务 | `my-api.data.svc.cluster.local:8080` | 最推荐：网关只管鉴权限流，业务逻辑在服务里 |
| Trino | `trino.trino.svc.cluster.local:8080` | 只读 /v1/info、/v1/statement 等 HTTP 端点 |
| Doris FE HTTP | `doris-fe-service.doris.svc.cluster.local:8030` | FE 的 HTTP 端口 8030 |
| Kyuubi REST | `<kyuubi-svc>.kyuubi.svc.cluster.local:10099` | 走 JDBC/REST 视版本而定 |

## 十二、Step 7：本地 NodePort 接入（从 Windows 本机验证）

NodePort 在本集群对外暴露，**用节点 IP 而不是 127.0.0.1**（教程 08/10/12 同款）。从 Windows 本机实测：

```bash
# 网关：无 Key -> 401
curl -s -o /dev/null -w 'code=%{http_code} time=%{time_total}s\n' http://192.168.40.180:31900/api/orders
# 实测：code=401 time=0.012s

# Admin：无 Key -> 401，带 Key -> 200
curl -s -o /dev/null -w 'code=%{http_code}\n' http://192.168.40.180:31901/apisix/admin/routes
# 实测：code=401
curl -s -o /dev/null -w 'code=%{http_code}\n' -H "X-API-KEY: a1b2c3d4e5f60718293a4b5c6d7e8f90" \
  http://192.168.40.180:31901/apisix/admin/routes
# 实测：code=200
```

| 入口 | 地址 | 用途 |
|---|---|---|
| 网关 | `http://192.168.40.180:31900` | 业务调用（带 `apikey` 头） |
| Admin API | `http://192.168.40.180:31901/apisix/admin` | 运维发布（带 `X-API-KEY` 头） |
| Admin UI | `http://192.168.40.180:31901/apisix/dashboard` | 浏览器可视化（`enable_admin_ui: true`） |

## 十三、验收清单

| # | 验收点 | 命令/期望（实测值） |
|---|---|---|
| 1 | 三处镜像走 Harbor | 渲染反查：apisix 3.8.0-debian / etcd latest / busybox 1.36，pullPolicy 全 IfNotPresent |
| 2 | Pod 就绪 | apisix 1/1、etcd 3×1/1、nginx-demo 1/1 均 Running |
| 3 | Service 端口 | apisix-gateway 80:31900、apisix-admin 9180:31901 |
| 4 | Admin 鉴权 | 无 Key 401、带 Key 200（`{"list":[],"total":0}`） |
| 5 | Consumer 发布 | PUT consumers/user_bi → 201，key=bi-key-2026 |
| 6 | Route 发布 | PUT routes/1 → 201 |
| 7 | 带 Key 调用 | `curl .../api/orders -H 'apikey: bi-key-2026'` → 200（nginx 欢迎页） |
| 8 | 无 Key 调用 | 3 次均 401 |
| 9 | 限流 | 干净 11 次：`200×10` + 第 11 次 `429`；响应头 `X-RateLimit-*` |
| 10 | 插件顺序 | 配额耗尽后：无 Key 仍 401、带 Key 429 → key-auth 先于 limit-count |
| 11 | 接真实后端 | `/api/trino/info` 带 Key → 200，返回 Trino 435 的 `/v1/info` JSON |
| 12 | 本机可达 | Windows curl 31900→401、31901→401/200，耗时 12~31ms |
| 13 | 资源 | apisix 148Mi + etcd 3×~16Mi ≈ 200Mi |

全过，这一节完成。

## 十四、小结

本教程打通了数据栈的「出口层」：**在 K8S 上用 Helm 部署 APISIX 3.8.0（网关 + 内置 etcd），用 Admin API 发布 Consumer 与 Route，实测了 200/401/429 三种状态码、验证了鉴权先于限流的插件顺序，并把它接到了真实数据服务（Trino）**。最关键的实测发现有三个：① **chart 3.x 的 Admin 配置在 `apisix.admin` 下**，且 `allow.ipList` 默认只放行 127.0.0.1——顶层 `admin.type` 和"忘记放开 allow"都会让 Admin API 在 NodePort 上不可用；② **bitnami etcd 子 chart 会校验镜像**，非标准镜像必须 `allowInsecureImages=true`；③ **limit-count 与 key-auth 有内置优先级**，鉴权天然在前，未鉴权请求不消耗配额。

至此数据栈从"存"到"用"再补上"管"：**PG/Iceberg（存数）→ Spark/SeaTunnel（入湖）→ Trino/Kyuubi/Doris（查询）→ DolphinScheduler（调度）→ DataHub（资产）→ APISIX（服务出口网关）**。所有对外数据 API 从 APISIX 过，鉴权、限流、审计有了一扇统一的门。

---

## 附录 A：本次实跑踩坑记录

1. **chart 3.x 的 Admin 在 `apisix.admin` 下，不是顶层 `admin`**
   原稿 `--set admin.type=NodePort --set admin.enabled=true` 在 chart 3.x 里是**无效键**，helm 不报错但 admin Service 仍是 ClusterIP，外部访问不通。**解法**：改用 `apisix.admin.type=NodePort`、`apisix.admin.nodePort=31901`。

2. **bitnami etcd 子 chart 镜像校验**
   `helm template` 报 `Original containers have been substituted for unrecognized ones ... Unrecognized images: harbor:443/hub/bitnami/etcd:latest`。**解法**：加 `etcd.global.security.allowInsecureImages=true`（bitnami 2024 起对所有子 chart 加的防伪校验）。

3. **etcd latest 的 imagePullPolicy 默认 Always**
   Harbor 只有 `bitnami/etcd:latest`，latest tag 下 K8S 默认 `imagePullPolicy: Always`，每次 Pod 重启都回源拉取（慢且不稳）。**解法**：显式 `etcd.image.pullPolicy=IfNotPresent`（渲染反查确认三处 pullPolicy 全是 IfNotPresent）。

4. **Admin API 默认只放行 127.0.0.1/24**
   values 默认 `apisix.admin.allow.ipList: [127.0.0.1/24]`，从 NodePort 外部调 Admin API 返回 `403` 或超时。**解法**：`ipList: [0.0.0.0/0]`（生产应按来源网段收紧）。

5. **chart 拒绝公开默认 Admin Key**
   用老默认 `edd1c9f034335f136f87ad84b625c8f1` / `4054f7cf07e344346cd3f287985e76a2` 会被 chart 直接 `fail`（`ADMIN KEY ERROR: ... publicly known default key`）。**解法**：显式设自造 32 位 hex，或干脆留空让 chart 随机生成到 Secret `apisix-admin-credentials`。

6. **插件顺序：鉴权要在限流前（已内置）**
   不必手写顺序——`key-auth` 优先级 2500 > `limit-count` 1002。实测：配额耗尽后无 Key 请求返回 **401 而非 429**，证明鉴权先执行、未鉴权请求不消耗配额。若真需要调整顺序，用插件的 `priority` 字段或 `_meta.priority`。

7. **不要把数据库裸地址写进 Route**
   Route 的 upstream 要指向**服务化后的地址**（自研查询服务 / Trino HTTP / Doris FE HTTP），而不是数据库的裸 IP:端口。裸连数据库等于绕过网关的鉴权与审计，gateway 就白装了。

8. **Admin 头 vs 调用方头别混**
   - Admin API 用 **`X-API-KEY`**（大写，值是 admin/viewer key）；
   - 业务调用用 **`apikey`**（key-auth 插件默认头，值是 Consumer 的 Key）。
   拿 `apikey` 调 Admin 会 401，拿 `X-API-KEY` 调业务路由不会命中 Consumer。

9. **limit-count 默认按 IP 计数**
   默认 `key_type=var, key=remote_addr`，同一出口 IP 的所有调用方共享一份配额。多租户场景要改 `key_type=consumer_name`，否则 A 用户能"挤占"B 用户的配额。

## 附录 B：values 文件全量参考（最终版）

见 Step 2 的 `/root/apisix-values/values.yaml`。本地留档：`working/apisix/values.yaml`。关键项速查：

| 项 | 值 |
|---|---|
| 命名空间 | `apisix` |
| release / chart | `apisix` / `apisix-3.1.0`（appVersion 3.21.0） |
| 主镜像 | `harbor:443/hub/apache/apisix:3.8.0-debian`（APISIX 3.8.0） |
| etcd 镜像 | `harbor:443/hub/bitnami/etcd:latest`（etcd 3.5.18，3 副本） |
| init 镜像 | `harbor:443/hub/library/busybox:1.36` |
| gateway | NodePort 31900 → 容器 9080 |
| admin | NodePort 31901 → 容器 9180 |
| Admin Key | `a1b2c3d4e5f60718293a4b5c6d7e8f90`（viewer `9f8e...b1a0`） |
| Consumer | `user_bi` / key `bi-key-2026` |
| Route 1 | `/api/orders` → `nginx-demo.apisix.svc.cluster.local:80`，key-auth + limit-count(10/60) + proxy-rewrite |
| Route 2 | `/api/trino/info` → `trino.trino.svc.cluster.local:8080/v1/info`，key-auth + proxy-rewrite |

## 附录 C：清场步骤（本篇部署默认保留）

```bash
# 1. 按清场约定：apisix ns 保留（后续演示/教程用），只删临时资源
#    演示后端 nginx-demo 保留（教程验证用）；如要删：
#    kubectl -n apisix delete svc nginx-demo && kubectl -n apisix delete pod nginx-demo

# 2. 如只想删两条业务路由（保留网关）：
#    curl -X DELETE http://192.168.40.180:31901/apisix/admin/routes/1 -H "X-API-KEY: $AK"
#    curl -X DELETE http://192.168.40.180:31901/apisix/admin/routes/2 -H "X-API-KEY: $AK"
#    curl -X DELETE http://192.168.40.180:31901/apisix/admin/consumers/user_bi -H "X-API-KEY: $AK"

# 3. 保留项（不要删）：
#    /opt/charts/apisix/apisix-3.1.0.tgz
#    /root/apisix-values/values.yaml
#    Harbor 里的 apisix / bitnami/etcd / busybox 镜像
#    NodePort 31900 / 31901

# 4. 如需彻底删除（一般不要做）：
#    helm -n apisix uninstall apisix
#    kubectl delete ns apisix        # 注意：内置 etcd 的 PVC 一并删除，路由全丢
```

## 附录 D：常见问题排查

| 现象 | 原因 | 处置 |
|---|---|---|
| Pod `ImagePullBackOff` | tag 没钉（拉了 3.21.0-ubuntu）/ 镜像不在 Harbor | 渲染反查镜像字符串，确认三处都指向 Harbor |
| `helm template` 报 `Original containers have been substituted` | bitnami 镜像校验 | 加 `etcd.global.security.allowInsecureImages=true` |
| `helm install` 报 `ADMIN KEY ERROR ... publicly known default key` | 用了老默认 Key | 自设 32 位 hex，或留空让 chart 生成 |
| Admin API 从外部 403/超时 | `apisix.admin.allow.ipList` 只含 127.0.0.1 | 改为 `0.0.0.0/0`（或来源网段） |
| Admin API 401 一直过不去 | 用了 `apikey` 头而非 `X-API-KEY` | Admin 用 `X-API-KEY`，业务用 `apikey` |
| 调用业务路由 404 `Route Not Found` | 刚 PUT 完 Route，etcd 同步有 1~2s 延迟 | 等 1~2 秒重试；或 `curl admin/routes` 确认已存在 |
| 调用一直 401 | Key 与 Consumer 不匹配 / Consumer 未建 | 先建 Consumer，核对 `key` 值 |
| 第 11 次不是 429 | 窗口内计数被前面测试调用占用 | 等 `time_window` 秒（60s）后再测，或重建 Route 重置计数 |
| 多调用方互相挤占配额 | limit-count 默认按 remote_addr | 改 `key_type=consumer_name` |
| etcd Pod 每次重启都慢 | latest tag 默认 pullPolicy Always | values 钉 `etcd.image.pullPolicy=IfNotPresent` |
| apisix Pod 卡 `Init:0/1` | wait-etcd 在等 etcd 就绪 | 等 etcd 1/1 后 apisix 会自动就绪 |
