#!/usr/bin/env bash
# =============================================================================
# scale-datahub.sh —— DataHub 整体启停（省内存开关）
#
# 背景：
#   DataHub 6 个组件常驻要吃 ~3.6 GiB（requests 3.75G，实际 RSS 更高）。
#   在只有 11.5G 的单机上，它和 Trino worker / Doris / APISIX 是互斥关系。
#   日常做数仓跑数时把 DataHub 停掉，需要做血缘/元数据实验时再拉起来。
#
#   实测：停 DataHub 后 node1 从 90% 降到 37% 左右，DS 的 OverLoad 保护随之自动解除。
#
# 用法：
#   ./scale-datahub.sh stop      # 全部缩到 0（释放内存）
#   ./scale-datahub.sh start     # 按依赖顺序拉起（MySQL→Kafka→OpenSearch→GMS→前端→Actions）
#   ./scale-datahub.sh status    # 查看当前副本数与访问地址
#   ./scale-datahub.sh restart   # stop + start
#
# 注意：
#   - PVC/PV 不会因为缩容而删除，元数据保留；这是"停机"不是"卸载"。
#   - 拉起后 MySQL 可能需要 30~60s 才 Ready，GMS 有就绪探针会自己等。
#   - DataHub 的 PVC 是 local-path，PV 绑死节点，必须配合 patch-scheduling.sh 固定落位。
# =============================================================================
set -euo pipefail

NS=datahub
DEPLOYS=(dh-datahub-gms dh-datahub-frontend dh-acryl-datahub-actions)
STATEFULS=(prerequisites-mysql prerequisites-kafka-controller opensearch-cluster-master)

stop_all() {
  echo ">> 停 DataHub（缩到 0，元数据保留）"
  for d in dh-datahub-frontend dh-acryl-datahub-actions dh-datahub-gms; do
    kubectl -n $NS scale deploy "$d" --replicas=0 >/dev/null && echo "   deploy/$d -> 0"
  done
  for s in opensearch-cluster-master prerequisites-kafka-controller prerequisites-mysql; do
    kubectl -n $NS scale sts "$s" --replicas=0 >/dev/null && echo "   sts/$s -> 0"
  done
  echo ">> 完成。内存应在 30s 内回落，可用 scripts/preflight-check.sh 复核。"
}

start_all() {
  echo ">> 启 DataHub（按依赖顺序）"
  kubectl -n $NS scale sts prerequisites-mysql --replicas=1 >/dev/null
  echo "   sts/prerequisites-mysql -> 1，等待 Ready…"
  kubectl -n $NS wait --for=condition=Ready pod -l app.kubernetes.io/name=prerequisites-mysql --timeout=240s

  kubectl -n $NS scale sts prerequisites-kafka-controller --replicas=1 >/dev/null
  kubectl -n $NS scale sts opensearch-cluster-master --replicas=1 >/dev/null
  echo "   sts/kafka + sts/opensearch -> 1，等待 Ready…"
  kubectl -n $NS wait --for=condition=Ready pod -l app.kubernetes.io/name=opensearch --timeout=300s

  kubectl -n $NS scale deploy dh-datahub-gms --replicas=1 >/dev/null
  echo "   deploy/dh-datahub-gms -> 1，等待 Ready…"
  kubectl -n $NS wait --for=condition=Ready pod -l app.kubernetes.io/name=datahub-gms --timeout=360s

  kubectl -n $NS scale deploy dh-datahub-frontend --replicas=1 >/dev/null
  kubectl -n $NS scale deploy dh-acryl-datahub-actions --replicas=1 >/dev/null
  kubectl -n $NS wait --for=condition=Ready pod -l app.kubernetes.io/name=datahub-frontend --timeout=300s

  echo ">> 全部 Ready。"
  status
}

status() {
  echo ">> DataHub 运行状态"
  kubectl -n $NS get deploy,sts --no-headers | awk '{printf "   %-12s %-38s %s/%s\n", $1, $2, $3, $4}'
  echo ">> 访问入口"
  local np
  np=$(kubectl -n $NS get svc dh-datahub-frontend -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || echo '')
  echo "   UI : http://<master-ip>:${np:-30745}   (datahub / datahub)"
  echo "   GMS: http://<master-ip>:$(kubectl -n $NS get svc dh-datahub-gms -o jsonpath='{.spec.ports[0].nodePort}' 2>/dev/null || echo 31099)/health"
}

case "${1:-status}" in
  stop)    stop_all ;;
  start)   start_all ;;
  restart) stop_all; sleep 5; start_all ;;
  status)  status ;;
  *) sed -n '2,26p' "$0"; exit 1 ;;
esac
