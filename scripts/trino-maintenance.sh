#!/usr/bin/env bash
# =============================================================================
# trino-maintenance.sh —— Trino 日常维护：查询历史与堆内存
#
# 两个真实场景：
#
# 1) 「某段血缘为什么没解析出来？」
#    DataHub 的 sql-queries source 靠解析 SQL 文本生成血缘。Trino 默认只保留最近
#    100 条查询（query.max-history=100），跑完一轮 DWD/DWS/ADS 后 CTAS 原文早就被
#    冲掉了，事后无法回溯。
#    → 调大到 5000 后，可以直接从 system.runtime.queries 捞原始 SQL。
#
# 2) 「node 内存冲上 85%+」
#    Trino worker 的堆会随跑数持续上涨（JVM 不主动还内存），单个 worker 可涨到 5.6G。
#    最省事的处理是滚重启 worker（coordinator 保留，客户端连接不断），堆立即回落。
#
# 用法：
#   ./trino-maintenance.sh history 5000   # 调大查询历史上限并重启 coordinator
#   ./trino-maintenance.sh recycle        # 滚动重启 worker 释放堆
#   ./trino-maintenance.sh info           # 看堆/查询数/未完成查询
#   ./trino-maintenance.sh top-sql        # 列出最近的 CTAS 语句
# =============================================================================
set -euo pipefail

NS=trino
COORD_DEPLOY=trino-coordinator
WORKER_DEPLOY=trino-worker

coord_pod() { kubectl -n $NS get pod --no-headers | awk '/trino-coordinator/{print $1; exit}'; }

set_history() {
  local n=${1:-5000}
  echo ">> 设置 query.max-history=$n"
  # 注意：config.properties 是整段覆盖，不是 patch 单行；漏字段会让 Trino 起不来
  kubectl -n $NS patch cm trino-coordinator --type=merge -p "{\"data\":{\"config.properties\":\"coordinator=true\nnode-scheduler.include-coordinator=false\nhttp-server.http.port=8080\nquery.max-memory=4GB\nquery.max-memory-per-node=1GB\ndiscovery.uri=http://localhost:8080\nquery.max-history=$n\n\"}}"
  kubectl -n $NS rollout restart deploy/$COORD_DEPLOY >/dev/null
  kubectl -n $NS rollout status deploy/$COORD_DEPLOY --timeout=300s
  echo ">> 生效。验证："
  kubectl -n $NS exec "$(coord_pod)" -- cat /etc/trino/config.properties | grep max-history
}

recycle() {
  echo ">> 滚动重启 trino-worker（释放堆，coordinator 不动）"
  kubectl -n $NS rollout restart deploy/$WORKER_DEPLOY >/dev/null
  kubectl -n $NS rollout status deploy/$WORKER_DEPLOY --timeout=240s
  sleep 30   # 等 cAdvisor 指标刷新
  kubectl top node
}

info() {
  local p; p=$(coord_pod)
  echo ">> Pod 与实时内存"
  kubectl -n $NS get pod -o wide
  kubectl -n $NS top pod 2>/dev/null || true
  echo
  echo ">> 集群节点状态（Trino 435 的 system.runtime.nodes 只有 5 列，堆信息走 JMX）"
  kubectl -n $NS exec "$p" -- trino --execute \
    "select node_id, http_uri, state, coordinator from system.runtime.nodes" 2>/dev/null \
    | grep -v '^WARNING' || true
  echo
  echo ">> 查询总数 / RUNNING / QUEUED"
  kubectl -n $NS exec "$p" -- trino --execute \
    "select count(*) total, count_if(state='RUNNING') running, count_if(state='QUEUED') queued from system.runtime.queries" 2>/dev/null \
    | grep -v '^WARNING' || true
}

top_sql() {
  local p; p=$(coord_pod)
  kubectl -n $NS exec "$p" -- trino --execute \
    "select query_id, substr(replace(query, chr(10), ' '), 1, 100) as q, created from system.runtime.queries where regexp_like(query, '(?i)create\s+table') order by created desc limit 20" 2>/dev/null || true
}

case "${1:-info}" in
  history) set_history "${2:-5000}" ;;
  recycle) recycle ;;
  info)    info ;;
  top-sql) top_sql ;;
  *) sed -n '2,30p' "$0" ;;
esac
