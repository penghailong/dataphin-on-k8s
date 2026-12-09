# registries —— 镜像仓库配置（实测原样公开）

这套环境能装上 15 个组件，前提是**镜像一律从内网 Harbor 拉**，一个都不从 `docker.io` 拉。这里放的是三台机器上真实生效的配置原文，可直接 `scp` 到目标机。

| 文件 | 目标路径 | 用在哪 |
|---|---|---|
| [`containerd-harbor-hosts.toml`](containerd-harbor-hosts.toml) | `/etc/containerd/certs.d/harbor:443/hosts.toml` | 三个 K8s 节点；信任自签证书的 Harbor（`skip_verify`） |
| [`containerd-dockerio-hosts.toml`](containerd-dockerio-hosts.toml) | `/etc/containerd/certs.d/docker.io/hosts.toml` | 三个 K8s 节点；官方镜像的加速通道 |
| [`daemon.master1.json`](daemon.master1.json) | `/etc/docker/daemon.json` | master1（Docker 26.1.4）：加速 + Harbor 设为 insecure |
| [`daemon.harbor-host.json`](daemon.harbor-host.json) | `/etc/docker/daemon.json` | `192.168.40.132`（Docker 19.03.7）：中转机，能 push 到本机 Harbor |

## 用法

```bash
# 节点（180/181/182）
mkdir -p /etc/containerd/certs.d/harbor:443 /etc/containerd/certs.d/docker.io
cp containerd-harbor-hosts.toml   /etc/containerd/certs.d/harbor:443/hosts.toml
cp containerd-dockerio-hosts.toml /etc/containerd/certs.d/docker.io/hosts.toml
systemctl restart containerd

# 有 Docker 的两台
cp daemon.master1.json    /etc/docker/daemon.json && systemctl restart docker      # 180
cp daemon.harbor-host.json /etc/docker/daemon.json && systemctl restart docker     # 132
```

## 两个必须知道的坑

1. **containerd 1.6 的 certs.d 是按 registry 分目录的**，`harbor` 和 `harbor:443` 是两个不同目录，写错一个就落到默认 `docker.io` 去拉，报 `no such host` 或 `401`。
2. **`skip_verify = true` 是必须的**：Harbor 的证书里没有独立 IP 的 SAN，且是自签 CA。node 侧 pull 靠 `skip_verify`，Docker 侧靠 `insecure-registries`——两条路都要配，只配一边会出现"集群能拉、`docker build` 推不上去"（本项目实测踩过：pull/push 正常，`docker build` 被证书校验拦下）。
