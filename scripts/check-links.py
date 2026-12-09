#!/usr/bin/env python3
# check-links.py —— 站内链接与锚点自检
#
# 检查：
#   1. 相对路径的文档链接，目标文件是否真实存在
#   2. 页内锚点（#xxx）是否能在目标文档的标题里找到（GitHub 的锚点是标题转 slug）
#
# 用法：
#   python3 scripts/check-links.py
# 退出码：0 全部通过；1 有问题
#
# 说明：GitHub 的中文锚点规则是"转小写 → 去掉标点 → 空格转连字符"，
#      这里按同一规则生成 slug；带 `-1` 这类重名后缀的标题不做校验（罕见）。

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

TARGETS = ["README.md", "CONTRIBUTING.md", "scripts/README.md", "docs/README.md", "tutorials/README.md"]
for d in ("docs", "tutorials"):
    p = os.path.join(ROOT, d)
    if os.path.isdir(p):
        TARGETS += ["%s/%s" % (d, f) for f in sorted(os.listdir(p)) if f.endswith(".md")]


def slugify(title):
    t = title.strip().lower()
    t = re.sub(r"`|\*|_", "", t)                 # 行内代码 / 强调符号
    t = re.sub(r"[^\w\u4e00-\u9fff\- ]", "", t)   # 只保留字母数字中文连字符空格
    t = t.replace(" ", "-")
    return t


def headings(path):
    out = set()
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            m = re.match(r"^(#{1,6})\s+(.*)$", line)
            if m:
                out.add(slugify(m.group(2)))
    return out


cache = {}
fail = 0
checked = 0
seen = set()

for rel in TARGETS:
    path = os.path.join(ROOT, rel)
    if not os.path.isfile(path):
        continue
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    base = os.path.dirname(path)

    for m in re.finditer(r"(?<!!)\[([^\]]*)\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)", text):
        raw = m.group(2)
        label = m.group(1)[:40]
        if raw.startswith(("http://", "https://", "mailto:", "tel:")):
            continue
        if re.match(r"^\.\./\.\./(issues|pulls|discussions)$", raw):   # GitHub 仓库级链接
            continue
        key = (rel, raw)
        if key in seen:
            continue
        seen.add(key)
        checked += 1

        target, _, anchor = raw.partition("#")
        target = target.strip()

        if not target:                                  # 纯页内锚点
            tgt_path = path
            tgt_rel = rel
        else:
            tgt_path = os.path.normpath(os.path.join(base, target))
            tgt_rel = os.path.relpath(tgt_path, ROOT).replace(os.sep, "/")

        if not os.path.exists(tgt_path):
            print("FAIL  文件不存在: %-46s <- %s (%s)" % (raw, rel, label))
            fail += 1
            continue

        if anchor and tgt_path.endswith(".md"):
            if tgt_path not in cache:
                cache[tgt_path] = headings(tgt_path)
            if anchor not in cache[tgt_path]:
                print("FAIL  锚点不存在: %-46s <- %s (%s)" % (raw, rel, label))
                fail += 1
                continue

        print("OK    %-52s <- %s" % (raw, rel))

print("-" * 78)
if fail:
    print("检查完成：%d 个链接中 %d 个有问题。" % (checked, fail))
    sys.exit(1)
print("检查完成：%d 个站内链接全部通过。" % checked)
