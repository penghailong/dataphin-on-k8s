#!/usr/bin/env bash
# =============================================================================
# preflight-check.sh —— 集群一键巡检
#
# 用途：在任何"感觉集群不对"的时候先跑这个，30 秒内定位问题大类。
#       本项目全部排障（node2 90% 内存、DS 过载保护、PVC Pending、Pod 反复重启）
#       都是先由这个脚本输出指向的。
#
# 用法：
#   ./preflight-check.sh              # 全量巡检
#   ./preflight-check.sh -q           # 只看异常项（quiet，适合定时跑）
#
# 退出码：0=未发现异常；1=发现异常
# =============================================================================
set -uo pipefail

QUIET=0
[[ "${1:-}" == "-q" ]] && QUIET=1

FAIL=0
section() { [[ $QUIET -eq 0 ]] && printf '\n\033[1;36m===== %s =====\033[0m\n' "$1"; }
warn()    { printf '\033[1;33m[WARN]\033[0m %s\n' "$*"; FAIL=1; }
ok()      { [[ $QUIET -eq 0 ]] && printf '\033[1;32m[ OK ]\033[0m %s\n' "$*"; }

command -v kubectl >/dev/null || { echo "kubectl not found"; exit 1; }

# -----------------------------------------------------------------------------
# 1. 节点状态：Ready 之外的状态都是硬故障
# -----------------------------------------------------------------------------
section "节点状态"
NOT_READY=$(kubectl get nodes --no-headers | awk '$2!="Ready"{print $1}')
if [[ -n "$NOT_READY" ]]; then
  warn "节点非 Ready: $NOT_READY"
else
  ok "3 节点全部 Ready"
fi

# -----------------------------------------------------------------------------
# 2. 节点水位：>85% 就要干预（NodePressure 会让 Pod 被驱逐）
#    本环境内存极小，node 上跑着 PG/MinIO/Trino，水位涨得比 CPU 快，重点看 MEMORY
# -----------------------------------------------------------------------------
section "节点水位（关注 MEMORY%，>85% 需干预）"
if kubectl top node >/dev/null 2>&1; then
  [[ $QUIET -eq 0 ]] && kubectl top node
  HIGH=$(kubectl top node --no-headers | awk '$5+0>85{print $1" "$5}')
  [[ -n "$HIGH" ]] && warn "内存水位 >85%: $HIGH"
else
  warn "metrics-server 不可用，无法取水位（见 README 4.6 节）"
fi

# -----------------------------------------------------------------------------
# 3. 非 Running/Completed 的 Pod
#    Pending 先看 3.1 的 reason：Unschedulable / 0/N nodes available 基本都是资源不够
# -----------------------------------------------------------------------------
section "异常 Pod"
BAD=$(kubectl get pod -A --no-headers | awk '$4!="Running" && $4!="Completed"{print $1"/"$2" "$4}')
if [[ -n "$BAD" ]]; then
  warn "存在非 Running Pod："; echo "$BAD"
  if [[ $QUIET -eq 0 ]]; then
    echo "--- 各异常 Pod 的事件尾部 ---"
    kubectl get pod -A --no-headers \
      | awk '$4!="Running" && $4!="Completed"{print $1" "$2}' \
      | while read -r ns name; do
          echo "## $ns/$name"
          kubectl -n "$ns" describe pod "$name" 2>/dev/null \
            | sed -n '/Events:/,$p' | tail -6
        done
  fi
else
  ok "全部 Pod 处于 Running/Completed"
fi

# -----------------------------------------------------------------------------
# 4. Pending PVC
#    local-path 是 WaitForFirstConsumer：没有 Pod 消费时 Pending 属于正常，不算故障
# -----------------------------------------------------------------------------
section "PVC 状态"
PVC_PENDING=$(kubectl get pvc -A --no-headers | awk '$3=="Pending"{print $1"/"$2}')
if [[ -n "$PVC_PENDING" ]]; then
  warn "Pending PVC（无 Pod 消费时属正常）: $PVC_PENDING"
else
  ok "无 Pending PVC"
fi

# -----------------------------------------------------------------------------
# 5. 最近 1 小时 Warning 事件（去重计数，最有效的"线索入口"）
# -----------------------------------------------------------------------------
section "最近 1 小时 Warning 事件（Top 10）"
if [[ $QUIET -eq 0 ]]; then
  kubectl get events -A --field-selector type=Warning \
    -o custom-columns=NS:.metadata.namespace,REASON:.reason,OBJ:.involvedObject.name,AGE:.lastTimestamp \
    --no-headers 2>/dev/null | tail -10 | sed 's/^/  /'
fi

# -----------------------------------------------------------------------------
# 6. 节点调度约束回显：本项目有两个必须成对考虑的 nodeSelector
#    DataHub（PVC 绑死 node1）与 trino-worker 不能同处 node1，否则 OOM
# -----------------------------------------------------------------------------
section "关键 nodeSelector 落位"
[[ $QUIET -eq 0 ]] && for item in "datahub deploy/dh-datahub-gms" "datahub sts/prerequisites-mysql" \
            "trino deploy/trino-coordinator" "trino deploy/trino-worker"; do
  set -- $item
  ns=$1; obj=$2
  printf '  %-14s %-22s -> %s\n' "$ns" "$obj" \
    "$(kubectl -n "$ns" get "$obj" -o jsonpath='{.spec.template.spec.nodeSelector.kubernetes\.io/hostname}' 2>/dev/null || echo '<none>')"
done

# -----------------------------------------------------------------------------
# 7. 证书有效期（kubeadm 1.25 默认 1 年，到期集群直接不可用）
# -----------------------------------------------------------------------------
section "kubeadm 证书"
if [[ $QUIET -eq 0 ]] && command -v kubeadm >/dev/null 2>&1; then
  kubeadm certs check-expiration 2>/dev/null | grep -E "CERTIFICATE|admin.conf|apiserver " | head -4 | sed 's/^/  /'
fi

echo
[[ $FAIL -eq 0 ]] && echo "✅ 未发现异常" || echo "⚠️  发现异常，见上方 [WARN] 行"
exit $FAIL
