#!/usr/bin/env bash
# =============================================================================
# patch-scheduling.sh —— 用 nodeSelector 固化组件落位
#
# 背景（这是本项目最痛的一个坑，务必先读）：
#   cluster 只有 3 台小内存 VM：master 3.7G、node1/node2 各 11.5G。
#   DataHub 6 个组件的 PVC 是 local-path，对应 PV 用 nodeAffinity **绑死节点**，
#   迁不走 —— 所以 DataHub 只能在「PV 所在的那台机器」上运行。
#   Trino 同时有 coordinator(2G) + worker(6.3G)，如果和 DataHub 挤同一台，
#   必然 OOM 并触发 DolphinScheduler 的 OverLoad 保护（工作流直接不跑）。
#
#   标准布局（已写入工作负载，重启不会漂移）：
#       DataHub 6 组件   -> xianchaonode1
#       trino-worker     -> xianchaonode2
#       trino-coordinator-> xianchaonode2
#
#   ⚠️ 改这两个 nodeSelector 必须成对考虑，否则一定 OOM。
#
# 用法：
#   ./patch-scheduling.sh show                    # 查看当前落位
#   ./patch-scheduling.sh datahub xianchaonode1   # 把 DataHub 6 组件钉到某节点
#   ./patch-scheduling.sh trino-worker xianchaonode2
#   ./patch-scheduling.sh standard                # 一键恢复标准布局
#   ./patch-scheduling.sh clear datahub           # 移除 nodeSelector（交回调度器）
#
# 已知坑：StatefulSet 改了 nodeSelector 后，**已经在 Pending 的 Pod 不会自动重建**，
#         必须手动 delete pod 才会按新约束重新调度。脚本已自动处理。
# =============================================================================
set -euo pipefail

DATAHUB_OBJS=(
  "deploy/dh-datahub-gms"
  "deploy/dh-datahub-frontend"
  "deploy/dh-acryl-datahub-actions"
  "sts/prerequisites-mysql"
  "sts/opensearch-cluster-master"
  "sts/prerequisites-kafka-controller"
)
TRINO_OBJS=("deploy/trino-coordinator" "deploy/trino-worker")

show() {
  echo "当前 nodeSelector 落位："
  printf '%-10s %-34s %-18s %s\n' NAMESPACE OBJECT NODE READY
  for spec in "datahub deploy/dh-datahub-gms" "datahub deploy/dh-datahub-frontend" \
              "datahub deploy/dh-acryl-datahub-actions" "datahub sts/prerequisites-mysql" \
              "datahub sts/opensearch-cluster-master" "datahub sts/prerequisites-kafka-controller" \
              "trino deploy/trino-coordinator" "trino deploy/trino-worker"; do
    set -- $spec; ns=$1; obj=$2
    node=$(kubectl -n "$ns" get "$obj" -o jsonpath='{.spec.template.spec.nodeSelector.kubernetes\.io/hostname}' 2>/dev/null || true)
    ready=$(kubectl -n "$ns" get "$obj" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo 0)
    want=$(kubectl -n "$ns" get "$obj" -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)
    printf '%-10s %-34s %-18s %s\n' "$ns" "$obj" "${node:-<none>}" "${ready:-0}/${want:-0}"
  done
}

apply_selector() {  # $1=ns $2=obj-list-name $3=node
  local ns=$1 node=$3
  shift 2
  local objs=("$@")
  for obj in "${objs[@]}"; do
    kubectl -n "$ns" patch "$obj" --type=merge \
      -p "{\"spec\":{\"template\":{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$node\"}}}}}" >/dev/null
    echo "  patched $ns/$obj -> $node"
    # STS 的 Pending Pod 不会因 selector 变更自动重建，按 Pod 名前缀清理
    if [[ "$obj" == sts/* ]]; then
      local name=${obj#sts/}
      for p in $(kubectl -n "$ns" get pod --no-headers 2>/dev/null | awk -v pre="$name-" '$1 ~ "^"pre && $3=="Pending"{print $1}'); do
        echo "    删除 Pending Pod $p（STS 不会自动重建）"
        kubectl -n "$ns" delete pod "$p" --wait=false >/dev/null
      done
    fi
  done
}

clear_selector() {  # $1=ns, rest=objs
  local ns=$1; shift
  for obj in "$@"; do
    kubectl -n "$ns" patch "$obj" --type=json \
      -p '[{"op":"remove","path":"/spec/template/spec/nodeSelector"}]' >/dev/null 2>&1 \
      && echo "  cleared $ns/$obj" || echo "  skip $ns/$obj (无 nodeSelector)"
  done
}

case "${1:-show}" in
  show) show ;;
  datahub)
    node=${2:?用法: $0 datahub <node-name>}
    echo "DataHub 6 组件 -> $node（PVC 绑死节点，节点选错会一直 Pending）"
    apply_selector datahub x "$node" "${DATAHUB_OBJS[@]}"
    ;;
  trino-worker)
    node=${2:?用法: $0 trino-worker <node-name>}
    echo "trino-worker -> $node（会和 DataHub 抢内存，两者不能同节点）"
    apply_selector trino x "$node" "deploy/trino-worker"
    ;;
  trino)
    node=${2:?用法: $0 trino <node-name>}
    apply_selector trino x "$node" "${TRINO_OBJS[@]}"
    ;;
  standard)
    echo "恢复标准布局：DataHub -> node1，trino-worker -> node2"
    echo "（coordinator 是无状态 Deployment，不固化，交给调度器）"
    apply_selector datahub x xianchaonode1 "${DATAHUB_OBJS[@]}"
    apply_selector trino  x xianchaonode2 "deploy/trino-worker"
    echo "等待滚动完成…"
    kubectl -n trino rollout status deploy/trino-worker --timeout=180s
    show
    ;;
  clear)
    case "${2:-}" in
      datahub) clear_selector datahub "${DATAHUB_OBJS[@]}" ;;
      trino)   clear_selector trino "${TRINO_OBJS[@]}" ;;
      *) echo "用法: $0 clear datahub|trino"; exit 1 ;;
    esac
    ;;
  *) sed -n '2,40p' "$0"; exit 1 ;;
esac
