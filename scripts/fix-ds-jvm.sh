#!/usr/bin/env bash
# =============================================================================
# fix-ds-jvm.sh —— 修复 DolphinScheduler「Master OverLoad」导致工作流不产生实例
#
# 现象：
#   点「上线 → 运行」后，工作流实例列表空白；Master 日志里刷：
#       Master OverLoad: JvmMemoryUsedPercentage 1.5563 > 0.9
#   即 JVM 内存使用率算出来是 155%，明显失真。
#
# 根因（关键）：
#   基础镜像的 JAVA_OPTS 带了 **-XX:-UseContainerSupport**（关闭容器感知）。
#   JVM 因此看不到 cgroup limit，把宿主机的 11.5G 当自己的上限，
#   而 DS 的 OSHI/JVM 指标采集按容器 limit（3Gi）折算 → 百分比 >1 → 判定过载，
#   Master 触发自我保护，拒绝分配任何工作流实例。
#
# 修复：
#   把 -XX:-UseContainerSupport 换成 -XX:+UseContainerSupport，并显式给出堆上限
#   （Heap 必须小于容器 limit，留出堆外/元空间/直接内存的空间）。
#
# 用法：
#   ./fix-ds-jvm.sh            # 应用修复并滚动重启
#   ./fix-ds-jvm.sh --check    # 只看当前配置
# =============================================================================
set -euo pipefail

NS=dolphinscheduler
DEPLOY=dolphinscheduler
WANT='-server -Xms512m -Xmx2g -Xmn512m -XX:+UseContainerSupport -XX:+IgnoreUnrecognizedVMOptions -Duser.timezone=Asia/Shanghai'

check() {
  echo ">> 当前 JAVA_OPTS"
  kubectl -n $NS get deploy $DEPLOY -o jsonpath='{range .spec.template.spec.containers[0].env[*]}{.name}={.value}{"\n"}{end}' \
    | grep -i '^JAVA_OPTS' || echo "   <未设置>"
  echo ">> 当前资源限制"
  kubectl -n $NS get deploy $DEPLOY -o jsonpath='{.spec.template.spec.containers[0].resources}'; echo
  echo
  echo ">> 判断标准：JAVA_OPTS 必须含 -XX:+UseContainerSupport，且不含 -XX:-UseContainerSupport"
  echo "           -Xmx 必须小于 memory limit（本例 2g < 3Gi）"
  echo
  echo ">> 最近是否还在报 OverLoad（有输出=仍在报）"
  kubectl -n $NS logs deploy/$DEPLOY --tail=2000 2>/dev/null | grep -c 'Master OverLoad' || true
}

if [[ "${1:-}" == "--check" ]]; then check; exit 0; fi

echo ">> 应用 JAVA_OPTS：$WANT"
kubectl -n $NS set env deploy/$DEPLOY JAVA_OPTS="$WANT" >/dev/null
echo ">> 滚动重启（会中断正在跑的工作流实例，先确认无运行中实例）"
kubectl -n $NS rollout restart deploy/$DEPLOY >/dev/null
kubectl -n $NS rollout status deploy/$DEPLOY --timeout=300s
echo
check
echo
echo ">> 验证：登录 DS → 运行工作流 → 应能看到实例；日志中 Master OverLoad 不再新增。"
