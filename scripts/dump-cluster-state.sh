#!/usr/bin/env bash
# =============================================================================
# dump-cluster-state.sh —— 导出集群实测快照
#
# 用途：本文档里所有"实测值"（节点规格、版本矩阵、Pod 分布、NodePort、
#       数仓行数）都由这个脚本产出，避免手抄过时数据。
#       写文档 / 交接 / 出问题时给同事看，一条命令生成一份 markdown。
#
# 用法：
#   ./dump-cluster-state.sh                 # 打印到 stdout
#   ./dump-cluster-state.sh > state.md      # 存盘
# =============================================================================
set -uo pipefail

H() { printf '\n## %s\n\n' "$1"; }
CODE() { printf '```\n'; cat; printf '```\n'; }

echo "# 集群状态快照"
echo
echo "- 采集时间：$(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "- 采集主机：$(hostname)"

H "1. 节点与可分配资源"
kubectl get nodes -o custom-columns=\
'NAME:.metadata.name,STATUS:.status.conditions[-1].type,KUBELET:.status.nodeInfo.kubeletVersion,RUNTIME:.status.nodeInfo.containerRuntimeVersion,CPU:.status.allocatable.cpu,MEM:.status.allocatable.memory,PODS:.status.allocatable.pods' | CODE

H "2. 节点实时水位"
kubectl top node 2>/dev/null | CODE

H "3. 命名空间"
kubectl get ns --no-headers | awk '{print $1}' | paste -sd' ' - | fold -w 100 | CODE

H "4. NodePort 服务"
kubectl get svc -A -o wide 2>/dev/null | awk '/NodePort/' | CODE

H "5. 工作负载"
kubectl get deploy,sts,ds -A --no-headers 2>/dev/null | CODE

H "6. CronJob"
kubectl get cronjob -A --no-headers 2>/dev/null | CODE

H "7. Pod 状态分布"
kubectl get pod -A --no-headers | awk '{print $4}' | sort | uniq -c | CODE

H "8. 每节点 Pod 数"
for n in $(kubectl get nodes --no-headers | awk '{print $1}'); do
  printf '%-20s %s\n' "$n" "$(kubectl get pod -A --field-selector spec.nodeName="$n" --no-headers 2>/dev/null | wc -l)"
done | CODE

H "9. 关键组件镜像"
while read -r ns obj; do
  [[ -z "${ns:-}" ]] && continue
  printf '%-18s %-28s %s\n' "$ns" "$obj" \
    "$(kubectl -n "$ns" get "$obj" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null)"
done <<'EOF' | CODE
minio deploy/minio
postgresql sts/pg-postgresql
iceberg deploy/iceberg-rest
trino deploy/trino-coordinator
trino deploy/trino-worker
dolphinscheduler deploy/dolphinscheduler
datahub deploy/dh-datahub-gms
datahub deploy/dh-datahub-frontend
datahub sts/opensearch-cluster-master
datahub sts/prerequisites-mysql
kyuubi deploy/kyuubi
monitoring deploy/kps-grafana
spark-operator deploy/spark-operator-controller
EOF

H "10. 集群组件版本"
printf 'kubeadm: %s\n' "$(kubeadm version -o short 2>/dev/null)"
printf 'containerd: %s\n' "$(containerd --version 2>/dev/null)"
printf 'calico: %s\n' "$(kubectl -n kube-system get ds calico-node -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null)"
printf 'kube-proxy mode: %s\n' "$(kubectl -n kube-system get cm kube-proxy -o jsonpath='{.data.config\.conf}' 2>/dev/null | awk -F': ' '/^mode/{print $2}')"
printf 'podSubnet: %s\n' "$(kubectl -n kube-system get cm kubeadm-config -o jsonpath='{.data.ClusterConfiguration}' 2>/dev/null | awk -F': ' '/podSubnet/{print $2}')"

H "11. StorageClass / PVC"
kubectl get sc 2>/dev/null | CODE
printf 'PVC 总数: %s\n' "$(kubectl get pvc -A --no-headers 2>/dev/null | wc -l)"

echo
echo "> 由 \`scripts/dump-cluster-state.sh\` 自动生成。"
