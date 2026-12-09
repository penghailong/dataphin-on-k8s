#!/usr/bin/env bash
# =============================================================================
# fix-ds-rbac.sh —— 修复两处 DolphinScheduler 权限问题
#
# 问题 A（高频刷错误日志）：
#   DS 容器日志每秒刷一条：
#       V1ConfigMap#Reflector loop failed ... configmaps is forbidden:
#       User "system:serviceaccount:dolphinscheduler:default" cannot list
#       resource "configmaps" in API group "" in the namespace "dolphinscheduler"
#   根因：DS 3.2.1 内部有 informer 监听自己 namespace 的 ConfigMap，但默认 SA 没有权限。
#   影响：不致命，但日志被刷满，排查其他问题时噪音极大（实测一天刷 3720+ 次）。
#   修复：补最小只读 Role（get/list/watch）。
#
# 问题 B（Runner 调 K8S API 403）：
#   Worker 里用 curl + SA token 调 K8S API 创建 Job（Shell 备选路线）时报 403。
#   修复：在 seatunnel namespace 授 batch/jobs 的 5 个动词。
#   ⚠️ 纯 SQL 路线不需要 B，因为 SQL 节点不创建 Job；只在走 Shell 路线时需要。
#
# 用法：
#   ./fix-ds-rbac.sh            # 两个都装（幂等）
#   ./fix-ds-rbac.sh configmap  # 只修 A
#   ./fix-ds-rbac.sh job        # 只修 B
#   ./fix-ds-rbac.sh verify     # 用 can-i 自检
# =============================================================================
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
MANI=$(cd "$HERE/../manifests" && pwd)
SA=system:serviceaccount:dolphinscheduler:default

fix_configmap() {
  echo ">> [A] 授予 dolphinscheduler ns 的 ConfigMap 只读权限"
  if [[ -f "$MANI/ds-configmap-rbac.yaml" ]]; then
    kubectl apply -f "$MANI/ds-configmap-rbac.yaml"
  else
    kubectl apply -f - <<'EOF'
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
EOF
  fi
  echo "   RBAC 由 API Server 热生效，无需重启 DS；下次 informer 重试即成功。"
}

fix_job() {
  echo ">> [B] 授予 seatunnel ns 的 batch/jobs 权限（Shell 路线才需要）"
  if [[ -f "$MANI/ds-rbac.yaml" ]]; then
    kubectl apply -f "$MANI/ds-rbac.yaml"
  else
    echo "   缺少 $MANI/ds-rbac.yaml"; exit 1
  fi
}

verify() {
  echo ">> can-i 自检（as $SA）"
  printf '   configmaps  %s\n' "$(kubectl auth can-i list configmaps -n dolphinscheduler --as=$SA)"
  printf '   jobs        %s\n' "$(kubectl auth can-i create jobs -n seatunnel --as=$SA)"
  echo
  echo ">> 近 5 分钟是否还有 Reflector 报错（0=已修复）"
  kubectl -n dolphinscheduler logs deploy/dolphinscheduler --since=5m 2>/dev/null \
    | grep -c 'Reflector loop failed' || true
}

case "${1:-all}" in
  configmap) fix_configmap ;;
  job)       fix_job ;;
  verify)    verify ;;
  all)       fix_configmap; fix_job; echo; verify ;;
  *) sed -n '2,26p' "$0" ;;
esac
