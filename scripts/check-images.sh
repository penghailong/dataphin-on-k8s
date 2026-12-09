#!/usr/bin/env bash
# check-images.sh —— 发布前自检：文档里引用的图片，在 GitHub 上能不能正常显示
#
# 检查项：
#   1. 引用路径在仓库内真实存在（相对路径，不能是本地绝对路径）
#   2. 文件名大小写与磁盘完全一致（GitHub 跑在 Linux 上，大小写敏感；Windows 不敏感，最易翻车）
#   3. 文件名不含中文 / 空格 / 特殊字符（URL 编码后容易出错，也不好排查）
#   4. 图片体积在合理范围（>5MB 会拖慢 GitHub 渲染）
#   5. SVG 自包含：不引用外部字体/图片/脚本（GitHub 用 <img> 渲染 SVG，外链会被拦，CSS 变量也不会注入）
#   6. 不使用 http(s) 外链图片（外链挂了文档就缺图）
#
# 用法：
#   ./scripts/check-images.sh            # 检查 README.md、docs/、tutorials/、manifests/ 下所有 md
#   ./scripts/check-images.sh README.md  # 只检查指定文件
#
# 退出码：0 全部通过；1 有问题
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT" || exit 1

if [ $# -gt 0 ]; then
  FILES="$*"
else
  FILES="README.md $(ls docs/*.md tutorials/*.md manifests/*.md scripts/README.md 2>/dev/null)"
fi

fail=0
total=0

printf '%-46s %-8s %s\n' "图片引用" "状态" "说明"
printf '%s\n' "------------------------------------------------------------------------------"

for md in $FILES; do
  [ -f "$md" ] || continue
  base_dir="$(dirname "$md")"

  # 提取 markdown 图片：![alt](path)  以及 <img src="path">
  refs="$(grep -oE '!\[[^]]*\]\([^)]+\)' "$md" 2>/dev/null | sed -E 's/^!\[[^]]*\]\(([^)]+)\)$/\1/'
          grep -oE '<img[^>]+src="[^"]+"' "$md" 2>/dev/null | sed -E 's/.*src="([^"]+)".*/\1/')"

  [ -z "$refs" ] && continue

  for ref in $refs; do
    total=$((total + 1))
    # 去掉 title（path "title"）与首尾空白
    path="${ref%% *}"

    case "$path" in
      https://img.shields.io/*|https://badgen.net/*)
        printf '%-46s %-8s %s\n' "$path" "OK" "徽章（白名单，shields.io/badgen）"
        continue ;;
      http://*|https://*)
        printf '%-46s %-8s %s\n' "$path" "FAIL" "外链图片，换成仓库内相对路径"
        fail=1; continue ;;
      /*|file://*)
        printf '%-46s %-8s %s\n' "$path" "FAIL" "本地绝对路径，GitHub 上必然 404"
        fail=1; continue ;;
    esac

    full="$base_dir/$path"
    full="$(printf '%s' "$full" | sed 's#^\./##')"

    if [ ! -e "$full" ]; then
      printf '%-46s %-8s %s\n' "$path" "FAIL" "文件不存在（$full）"
      fail=1; continue
    fi

    # 大小写校验：用父目录里真实文件名的集合做精确比对
    parent="$(dirname "$full")"
    want="$(basename "$full")"
    if ! ls -1 "$parent" 2>/dev/null | grep -qxF "$want"; then
      printf '%-46s %-8s %s\n' "$path" "FAIL" "大小写不一致（GitHub 区分大小写）"
      fail=1; continue
    fi

    # 文件名是否含中文/空格
    case "$want" in
      *[!\ -~]*)
        printf '%-46s %-8s %s\n' "$path" "WARN" "文件名含非 ASCII 或空格，建议改英文"
        ;;
    esac

    # 体积
    size_kb=$(( ( $(wc -c < "$full") + 1023 ) / 1024 ))
    if [ "$size_kb" -gt 5120 ]; then
      printf '%-46s %-8s %s\n' "$path" "WARN" "超过 5MB（${size_kb}KB），GitHub 渲染会慢"
    fi

    # SVG 自包含校验
    case "$want" in
      *.svg|*.SVG)
        ext="$(grep -nE 'href="https?://|url\((['"'"'"]?)https?://|<script|@import' "$full" 2>/dev/null | head -3)"
        if [ -n "$ext" ]; then
          printf '%-46s %-8s %s\n' "$path" "FAIL" "SVG 引用了外部资源/脚本，GitHub 上会渲染异常"
          fail=1; continue
        fi
        if ! grep -q 'viewBox=' "$full"; then
          printf '%-46s %-8s %s\n' "$path" "WARN" "SVG 缺少 viewBox，缩放可能变形"
        fi
        ;;
    esac

    printf '%-46s %-8s %s\n' "$path" "OK" "exists, ${size_kb}KB"
  done
done

echo "------------------------------------------------------------------------------"
if [ "$fail" -eq 0 ]; then
  echo "检查完成：${total} 处图片引用全部通过。"
  exit 0
else
  echo "检查完成：${total} 处引用中存在问题（标记 FAIL 的必须修复）。"
  exit 1
fi
