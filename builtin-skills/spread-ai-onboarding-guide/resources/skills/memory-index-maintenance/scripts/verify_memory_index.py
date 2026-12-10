#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""工程约束记忆索引一致性校验脚本（memory-index-maintenance 技能配套工具）。

设计边界
--------
本脚本**只做程序化的确定性结构校验**：
- C2  显式路径与视觉/媒体资产存在性（模块目录前缀、少量标杆样板、mockups/slices 资产，零幽灵引用）
- C6  L0/L0.5 路由表与 FEAT 定义双向一致
- C7  路由表锚点可解析
- C8  路由表 UI/技术链接可解析
- C9  每个 [FEAT-ID] 块四字段纯约束结构完整性（逐块校验）
- C10 Cascade Links 悬空引用（支持单行与多行列表）
- C11 全文悬空 FEAT 引用
- C12 内部 .md 引用零死链（同时覆盖反引号与 Markdown 链接）
- C13 文档计数声明与磁盘实际文件数一致
- C14 业务域总表（00-domain-boundaries.md）与 domain-*.md 双向覆盖及模块目录前缀非空
- C15 UI 页面规范（page-*.md）三节结构完整性

本体系只沉淀作为“因”的项目长期约束（业务需求、代码结构、UI 视觉基准与交互规范、技术架构与可选运维）；
项目源码范围与单文件完整实现语义统一由 codebase-rag + 搜索与源码实读承担。

参数原则
--------
脚本内**不硬编码任何具体项目路径**。默认值来自 SKILL.md 的统一文档结构规范，
一切项目差异（仓库前缀、文档范围、链接目录映射、计数声明）均由 CLI 参数提供。
"""

from __future__ import annotations

import argparse
import glob as globmod
import json
import os
import re
import sys

# ---- 默认值：来自 SKILL.md 的纯约束文档结构规范，与具体项目无关 ---------------

DEFAULT_FEAT_REGEX = r"^###\s*\[(FEAT-[A-Za-z0-9]+-\d+)\]"
DEFAULT_REQUIRED_FIELDS = (
    "业务目标",
    "当前生效的业务需求约束",
    "Cascade Links",
    "关联外部索引指针",
)
DEFAULT_PAGE_SECTIONS = (
    "视觉基准与宏观布局约束",
    "交互状态机与体验红线",
    "视觉与媒体资产映射表",
)
DEFAULT_CASCADE_MARKER = "Cascade Links"
DEFAULT_ROUTE_ROW_REGEX = r"^\|\s*`(FEAT-[A-Za-z0-9]+-\d+)`\s*\|(.+)$"
DEFAULT_ANCHOR_REGEX = r"`([^`#\s]+\.md)#(FEAT-[A-Za-z0-9]+-\d+)`"
DEFAULT_MD_LINK_REGEX = r"`([^`]+?\.md)`"
DEFAULT_IGNORE_FEAT_TOKENS = ("FEAT-ID",)

PASS, FAIL, WARN, INFO, SKIP = "PASS", "FAIL", "WARN", "INFO", "SKIP"

_BACKTICK_RE = re.compile(r"`([^`\n]+)`")
_MD_LINK_TARGET_RE = re.compile(r"\]\(([^)\s]+)\)")
_FEAT_FIELD_BULLET_RE = re.compile(r"^\s*-\s*\*\*")
_H2_RE = re.compile(r"^##\s+(.+)$", re.M)


def norm(path: str) -> str:
    return path.replace(os.sep, "/")


def parse_pair(spec: str, flag: str) -> tuple[str, str]:
    if "::" not in spec:
        raise argparse.ArgumentTypeError(f"{flag} 需要 A::B 形式，收到: {spec!r}")
    a, b = spec.split("::", 1)
    return a.strip(), b.strip()


class Doc:
    __slots__ = ("path", "text", "lines")

    def __init__(self, path: str, text: str):
        self.path = path
        self.text = text
        self.lines = text.splitlines()


class Result:
    __slots__ = ("code", "name", "status", "items", "summary")

    def __init__(self, code: str, name: str, status: str, summary: str, items=None):
        self.code = code
        self.name = name
        self.status = status
        self.summary = summary
        self.items = items or []


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="verify_memory_index.py",
        description="工程约束记忆索引一致性校验（确定性结构检查，不做语义推理）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    p.add_argument("--repo-root", required=True, help="仓库根目录（所有相对路径以此为基）")

    g = p.add_argument_group("文档范围")
    g.add_argument("--doc", action="append", required=True, metavar="GLOB",
                   help="记忆文档 glob，可重复。例：--doc '.agent/**/*.md' --doc 'AGENTS.md'")

    g = p.add_argument_group("路径与资产存在性校验")
    g.add_argument("--path-prefix", action="append", default=None, metavar="STR",
                   help="文档中需校验磁盘存在性的仓库相对路径前缀（如子仓库名或 src），可重复")
    g.add_argument("--internal-ref-prefix", action="append", default=None, metavar="STR",
                   help="需要做存在性校验的内部引用路径前缀，可重复（默认 '.agent/'）")
    g.add_argument("--allow", action="append", default=[], metavar="TOKEN",
                   help="豁免某个具体路径或示例占位写法，可重复")

    g = p.add_argument_group("业务域与 FEAT 结构")
    g.add_argument("--feat-doc", action="append", default=None, metavar="GLOB",
                   help="含 FEAT 定义的域规约文档 glob，可重复；不给则用 --doc 全集")
    g.add_argument("--feat-regex", default=DEFAULT_FEAT_REGEX,
                   help="FEAT 标题正则，捕获组 1 必须是 FEAT-ID")
    g.add_argument("--required-field", action="append", default=None, metavar="STR",
                   help="每个 FEAT 块必须包含的字段名，可重复；默认按纯约束四字段逐块校验")
    g.add_argument("--cascade-marker", default=DEFAULT_CASCADE_MARKER,
                   help="级联字段的标记文本（默认 'Cascade Links'）")
    g.add_argument("--ignore-feat-token", action="append", default=None, metavar="STR",
                   help="不算悬空引用的字面术语，可重复（默认 'FEAT-ID'）")
    g.add_argument("--boundary-doc", default=None, metavar="PATH",
                   help="业务域边界总表路径（相对 repo-root），例 '.agent/01-business-and-features/00-domain-boundaries.md'；给了才做 C14")

    g = p.add_argument_group("UI 页面规范结构")
    g.add_argument("--page-doc", action="append", default=None, metavar="GLOB",
                   help="UI 页面规范文档 glob，例 '.agent/03-ui-current-state/pages/page-*.md'；给了才做 C15")
    g.add_argument("--page-section", action="append", default=None, metavar="STR",
                   help="每份页面规范必须包含的二级章节关键字，可重复；默认按标准三节校验")

    g = p.add_argument_group("路由表与跨文档链接")
    g.add_argument("--route-doc", action="append", default=None, metavar="GLOB_OR_PATH",
                   help="L0/L0.5 路由表文档或 glob（相对 repo-root，可重复）；给了才做 C6/C7/C8")
    g.add_argument("--route-row-regex", default=DEFAULT_ROUTE_ROW_REGEX,
                   help="路由表行正则，捕获组 1 必须是 FEAT-ID")
    g.add_argument("--anchor-base", default=None, metavar="DIR",
                   help="路由表锚点里 domain-*.md 相对路径的基目录，例 '.agent/01-business-and-features'")
    g.add_argument("--link-base", action="append", type=lambda s: parse_pair(s, "--link-base"),
                   default=[], metavar="PREFIX::DIR",
                   help="路由表链接列的文件名前缀→目录映射，可重复。"
                        "例：--link-base 'page-::.agent/03-ui-current-state/pages/'")

    g = p.add_argument_group("计数声明")
    g.add_argument("--count-claim", action="append", type=lambda s: parse_pair(s, "--count-claim"),
                   default=[], metavar="REGEX::GLOB",
                   help="校验文档声称的数量与磁盘实际数量，可重复。REGEX 捕获组 1 为声称值")

    g = p.add_argument_group("输出")
    g.add_argument("--format", choices=("text", "json"), default="text")
    g.add_argument("--verbose", action="store_true", help="列出全部命中项，而不只是前 N 条")
    g.add_argument("--limit", type=int, default=25, help="text 模式下每项最多列多少条（默认 25）")
    g.add_argument("--warn-as-fail", action="store_true", help="WARN 也计入失败退出码")
    return p


def expand_doc_globs(repo_root: str, patterns: list[str]) -> list[str]:
    out: set[str] = set()
    for pat in patterns:
        hits = globmod.glob(os.path.join(repo_root, pat), recursive=True)
        for h in hits:
            if os.path.isfile(h):
                out.add(norm(os.path.relpath(h, repo_root)))
        if not hits and os.path.isfile(os.path.join(repo_root, pat)):
            out.add(norm(pat))
    return sorted(out)


def extract_path_candidates(line: str) -> list[tuple[str, str]]:
    """提取行内路径候选，返回 (token, source_kind)，source_kind 为 'backtick' 或 'mdlink'。"""
    tokens: list[tuple[str, str]] = [(m, "backtick") for m in _BACKTICK_RE.findall(line)]
    for target in _MD_LINK_TARGET_RE.findall(line):
        if "://" not in target and not target.startswith("#"):
            tokens.append((target, "mdlink"))
    return tokens


def is_template_or_pattern(tok: str) -> bool:
    if any(ch in tok for ch in ("*", "?", "{", "}", "<", ">", "…", "~")):
        return True
    if "xxx" in tok.lower():
        return True
    return False


def split_feat_blocks(text: str, feat_re: re.Pattern[str]) -> list[tuple[str, str]]:
    """按 ### [FEAT-XXX-NN] 标题将文档切分为独立的 (feat_id, block_text) 列表。"""
    matches = list(feat_re.finditer(text))
    blocks: list[tuple[str, str]] = []
    for idx, match in enumerate(matches):
        start = match.start()
        end = matches[idx + 1].start() if idx + 1 < len(matches) else len(text)
        blocks.append((match.group(1), text[start:end]))
    return blocks


def extract_cascade_section_lines(block: str, cascade_marker: str) -> list[str]:
    """提取单个 FEAT 块内 Cascade Links 字段（含多行缩进子项）对应的所有行。"""
    collected: list[str] = []
    in_cascade = False
    for line in block.splitlines():
        if not in_cascade:
            if _FEAT_FIELD_BULLET_RE.match(line) and cascade_marker in line:
                in_cascade = True
                collected.append(line)
        else:
            # 遇到下一个顶层字段项或新的标题即结束 Cascade Links 段
            if _FEAT_FIELD_BULLET_RE.match(line) or line.lstrip().startswith("#"):
                break
            collected.append(line)
    return collected


def resolve_md_ref(
    doc_rel: str,
    tok: str,
    source_kind: str,
    internal_prefixes: tuple[str, ...],
    path_prefix_heads: tuple[str, ...],
) -> tuple[bool, str | None]:
    """解析内部 .md 引用路径；返回 (是否纳入 C12 校验, 相对 repo_root 的目标路径)。"""
    cleaned = tok.split("#")[0].strip()
    if not cleaned.endswith(".md") or cleaned.startswith("/"):
        return False, None
    if any(cleaned.startswith(p) for p in path_prefix_heads):
        return False, None
    if any(cleaned.startswith(p) for p in internal_prefixes):
        return True, norm(cleaned)
    # 仅对标准 Markdown 链接 [text](relative/path.md) 做相对当前文档目录的解析
    if source_kind == "mdlink":
        joined = norm(os.path.normpath(os.path.join(os.path.dirname(doc_rel), cleaned)))
        if any(joined.startswith(p) for p in internal_prefixes):
            return True, joined
    return False, None


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:
            pass

    args = build_parser().parse_args(argv)
    repo_root = os.path.abspath(args.repo_root)
    if not os.path.isdir(repo_root):
        print(f"[FATAL] --repo-root 不是目录: {repo_root}", file=sys.stderr)
        return 2

    path_prefixes = args.path_prefix or []
    required_fields = tuple(args.required_field) if args.required_field else DEFAULT_REQUIRED_FIELDS
    page_sections = tuple(args.page_section) if args.page_section else DEFAULT_PAGE_SECTIONS
    ignore_feat = tuple(args.ignore_feat_token) if args.ignore_feat_token else DEFAULT_IGNORE_FEAT_TOKENS
    internal_prefixes = tuple(args.internal_ref_prefix) if args.internal_ref_prefix else (".agent/",)
    allowed = set(args.allow)

    doc_paths = expand_doc_globs(repo_root, args.doc)
    if not doc_paths:
        print("[FATAL] --doc 没有匹配到任何文件", file=sys.stderr)
        return 2
    docs = {}
    for rel in doc_paths:
        with open(os.path.join(repo_root, rel), encoding="utf-8", errors="replace") as fh:
            docs[rel] = Doc(rel, fh.read())

    feat_doc_paths = expand_doc_globs(repo_root, args.feat_doc) if args.feat_doc else doc_paths
    feat_doc_paths = [d for d in feat_doc_paths if d in docs]

    results: list[Result] = []

    # ---------- C2 显式路径与内部资产存在性（模块目录前缀、标杆样板、mockups/slices 视觉资产） ----------
    checked_paths: dict[str, list[tuple[str, int]]] = {}
    path_prefix_heads = tuple(p.rstrip("/") + "/" for p in path_prefixes if p.strip("/"))
    check_prefixes = tuple(p.rstrip("/") + "/" for p in (*path_prefixes, *internal_prefixes) if p.strip("/"))
    for rel, doc in docs.items():
        for i, line in enumerate(doc.lines, start=1):
            for raw_tok, _kind in extract_path_candidates(line):
                tok = raw_tok.split("#")[0].strip()
                if not tok or tok in allowed or tok.startswith("/") or " " in tok:
                    continue
                if tok.endswith(".md") and any(tok.startswith(p) for p in internal_prefixes):
                    # .md 内部引用由 C12 专项处理，避免重复报错
                    continue
                if not any(tok.startswith(p) for p in check_prefixes):
                    continue
                if is_template_or_pattern(tok):
                    continue
                checked_paths.setdefault(tok, []).append((rel, i))

    ghost = sorted(
        t for t in checked_paths
        if not os.path.exists(os.path.join(repo_root, t.rstrip("/")))
    )
    ghost_detail = [f"{t}  <- {', '.join(f'{d}:{l}' for d, l in checked_paths[t][:3])}" for t in ghost]
    results.append(Result(
        "C2", "显式路径与视觉资产存在性（零幽灵引用）",
        FAIL if ghost else PASS,
        f"{len(checked_paths)} 条唯一显式路径/资产，{len(ghost)} 条幽灵",
        ghost_detail,
    ))

    # ---------- FEAT 定义集合 ----------
    feat_re = re.compile(args.feat_regex, re.M)
    defined: dict[str, str] = {}
    dup_defined: list[str] = []
    for rel in feat_doc_paths:
        for fid, _ in split_feat_blocks(docs[rel].text, feat_re):
            if fid in defined:
                dup_defined.append(f"{fid}: {defined[fid]} 与 {rel}")
            defined[fid] = rel

    # ---------- C9 FEAT 约束字段完整性（逐块校验） ----------
    struct_bad: list[str] = []
    if dup_defined:
        struct_bad.extend(f"重复 FEAT 定义: {item}" for item in dup_defined)
    for rel in feat_doc_paths:
        for fid, block in split_feat_blocks(docs[rel].text, feat_re):
            bullet_lines = [line for line in block.splitlines() if _FEAT_FIELD_BULLET_RE.match(line)]
            missing = [f for f in required_fields if not any(f in line for line in bullet_lines)]
            if missing:
                struct_bad.append(f"{fid} ({rel}): 缺少字段 {', '.join(missing)}")

    results.append(Result(
        "C9", f"FEAT 约束字段结构完整性（逐块 {len(required_fields)} 字段）",
        FAIL if struct_bad else PASS,
        f"{len(defined)} 个 FEAT / {len(feat_doc_paths)} 份文档",
        struct_bad,
    ))

    # ---------- C10 Cascade 悬空（支持单行与多行列表） ----------
    dang = []
    for rel in feat_doc_paths:
        for fid, block in split_feat_blocks(docs[rel].text, feat_re):
            for line in extract_cascade_section_lines(block, args.cascade_marker):
                for ref in re.findall(r"FEAT-[A-Za-z0-9]+-\d+", line):
                    if ref not in defined:
                        dang.append(f"{fid} -> {ref}  ({rel})")
    results.append(Result(
        "C10", "Cascade Links 悬空引用",
        FAIL if dang else PASS, f"{len(dang)} 处", dang))

    # ---------- C11 全文悬空 FEAT 引用 ----------
    all_ids = set()
    for rel, doc in docs.items():
        all_ids |= {(m, rel) for m in re.findall(r"\bFEAT-[A-Za-z0-9]+(?:-\d+)?\b", doc.text)}
    dangling = sorted({m for m, _ in all_ids if m not in defined and m not in ignore_feat})
    d_detail = [f"{m}  <- {', '.join(sorted({r for mm, r in all_ids if mm == m})[:3])}" for m in dangling]
    results.append(Result(
        "C11", "悬空 FEAT 引用（全文）",
        FAIL if dangling else PASS, f"{len(dangling)} 个", d_detail))

    # ---------- C6/C7/C8 路由表 ----------
    if args.route_doc:
        route_rels = expand_doc_globs(repo_root, [norm(p) for p in args.route_doc])
        if not route_rels:
            results.append(Result("C6", "路由表与 FEAT 定义双向一致", FAIL, f"--route-doc 未找到: {args.route_doc}", []))
            results.append(Result("C7", "路由表锚点可解析", SKIP, "路由表未找到", []))
            results.append(Result("C8", "路由表 UI/技术链接可解析", SKIP, "路由表未找到", []))
        else:
            rows_with_src = []
            row_id_locs: dict[str, list[str]] = {}
            for route_rel in route_rels:
                if route_rel in docs:
                    route_text = docs[route_rel].text
                else:
                    with open(os.path.join(repo_root, route_rel), encoding="utf-8", errors="replace") as fh:
                        route_text = fh.read()
                for fid, rest in re.findall(args.route_row_regex, route_text, re.M):
                    rows_with_src.append((route_rel, fid, rest))
                    row_id_locs.setdefault(fid, []).append(route_rel)

            row_ids = set(row_id_locs)
            only_def = sorted(set(defined) - row_ids)
            only_row = sorted(row_ids - set(defined))
            dup_rows = sorted((fid, locs) for fid, locs in row_id_locs.items() if len(locs) > 1)
            bad = (
                [f"已定义但路由表缺行: {i}" for i in only_def]
                + [f"路由表有行但未定义: {i}" for i in only_row]
                + [f"路由表重复登记: {fid} ({', '.join(locs)})" for fid, locs in dup_rows]
            )
            route_summary = (
                f"路由表 {len(rows_with_src)} 行 / 定义 {len(defined)} 个"
                if len(route_rels) == 1
                else f"路由表 {len(rows_with_src)} 行（{len(route_rels)} 份） / 定义 {len(defined)} 个"
            )
            results.append(Result(
                "C6", "路由表与 FEAT 定义双向一致",
                FAIL if bad else PASS,
                route_summary, bad))

            anchor_bad, link_bad = [], []
            anchor_re = re.compile(DEFAULT_ANCHOR_REGEX)
            link_bases = dict(args.link_base)
            for route_rel, fid, rest in rows_with_src:
                src_tag = f"{fid} ({route_rel})"
                whole = fid + " " + rest
                found_anchor = False
                for m in anchor_re.finditer(whole):
                    found_anchor = True
                    md, target = m.group(1), m.group(2)
                    if target != fid:
                        anchor_bad.append(f"{src_tag}: 锚点 ID 与行 ID 不一致 -> {target}")
                    base = args.anchor_base or ""
                    full = norm(os.path.join(base, md)) if base else norm(md)
                    if not os.path.exists(os.path.join(repo_root, full)):
                        anchor_bad.append(f"{src_tag}: 锚点文件不存在 -> {full}")
                    elif full in docs and target not in re.findall(args.feat_regex, docs[full].text, re.M):
                        anchor_bad.append(f"{src_tag}: {full} 内没有该 FEAT 标题")
                if not found_anchor:
                    anchor_bad.append(f"{src_tag}: 行内找不到 `xxx.md#FEAT-*` 形式的锚点")
                for m in re.finditer(DEFAULT_MD_LINK_REGEX, whole):
                    fn = m.group(1)
                    if "#" in fn:
                        continue
                    matched = False
                    for prefix, directory in link_bases.items():
                        if os.path.basename(fn).startswith(prefix):
                            matched = True
                            target = norm(os.path.join(directory.rstrip("/"), os.path.basename(fn)))
                            if not os.path.exists(os.path.join(repo_root, target)):
                                link_bad.append(f"{src_tag}: {prefix} -> {target} 不存在")
                    if not matched and link_bases:
                        link_bad.append(f"{src_tag}: 链接 {fn} 无匹配的 --link-base 前缀映射")
            results.append(Result(
                "C7", "路由表锚点可解析",
                FAIL if anchor_bad else PASS, f"{len(anchor_bad)} 处", anchor_bad))
            results.append(Result(
                "C8", "路由表 UI/技术链接可解析",
                FAIL if link_bad else (SKIP if not link_bases else PASS),
                f"{len(link_bad)} 处" if link_bases else "未提供 --link-base", link_bad))
    else:
        for code, name in (("C6", "路由表与 FEAT 定义双向一致"),
                           ("C7", "路由表锚点可解析"),
                           ("C8", "路由表 UI/技术链接可解析")):
            results.append(Result(code, name, SKIP, "未提供 --route-doc", []))

    # ---------- C12 内部 .md 引用（反引号 + Markdown 链接） ----------
    ref_bad, ref_tpl = [], []
    for rel, doc in docs.items():
        for i, line in enumerate(doc.lines, start=1):
            for raw_tok, source_kind in extract_path_candidates(line):
                in_scope, target = resolve_md_ref(rel, raw_tok, source_kind, internal_prefixes, path_prefix_heads)
                if not in_scope or not target:
                    continue
                if is_template_or_pattern(target):
                    ref_tpl.append(f"{target}  <- {rel}:{i}")
                    continue
                if not os.path.exists(os.path.join(repo_root, target)):
                    ref_bad.append(f"{target}  <- {rel}:{i}")
    results.append(Result(
        "C12", "内部 .md 引用死链",
        FAIL if ref_bad else PASS, f"{len(ref_bad)} 处死链，{len(ref_tpl)} 处模板占位（合法）", ref_bad))

    # ---------- C13 计数声明 ----------
    for regex, pattern in args.count_claim:
        try:
            cre = re.compile(regex)
        except re.error as exc:
            results.append(Result("C13", f"计数声明 {pattern}", FAIL, f"正则无效: {exc}", []))
            continue
        actual = len([h for h in globmod.glob(os.path.join(repo_root, pattern), recursive=True)
                      if os.path.isfile(h)])
        claims = []
        for rel, doc in docs.items():
            for i, line in enumerate(doc.lines, start=1):
                for m in cre.finditer(line):
                    try:
                        claims.append((int(m.group(1)), rel, i, line.strip()[:120]))
                    except (IndexError, ValueError):
                        continue
        if not claims:
            results.append(Result("C13", f"计数声明 vs {pattern}", WARN, "文档里没找到该计数声明", []))
            continue
        wrong = [f"声称 {c} 实际 {actual}  <- {rel}:{ln}  |  {txt}" for c, rel, ln, txt in claims if c != actual]
        results.append(Result(
            "C13", f"计数声明 vs {pattern}",
            FAIL if wrong else PASS,
            f"{len(claims)} 处声明，实际 {actual}", wrong))

    # ---------- C14 业务域总表与 domain-*.md 双向覆盖及模块目录前缀 ----------
    if args.boundary_doc:
        b_rel = norm(args.boundary_doc)
        b_path = os.path.join(repo_root, b_rel)
        if not os.path.isfile(b_path):
            results.append(Result("C14", "业务域总表与模块目录前缀映射", FAIL, f"--boundary-doc 不存在: {b_rel}", []))
        else:
            b_text = docs[b_rel].text if b_rel in docs else open(b_path, encoding="utf-8", errors="replace").read()
            expected_domains = {os.path.basename(p) for p in feat_doc_paths if os.path.basename(p).startswith("domain-")}
            found_domains: dict[str, list[str]] = {}
            prefix_heads = tuple(p.rstrip("/") + "/" for p in path_prefixes if p.strip("/"))
            for line in b_text.splitlines():
                if not line.lstrip().startswith("|"):
                    continue
                dom_hits = re.findall(r"`(domain-[A-Za-z0-9_-]+\.md)`", line)
                if not dom_hits:
                    continue
                row_paths = [
                    tok for tok in _BACKTICK_RE.findall(line)
                    if not tok.endswith(".md") and (not prefix_heads or any(tok.startswith(h) for h in prefix_heads))
                ]
                for dom in dom_hits:
                    found_domains.setdefault(dom, []).extend(row_paths)
            b_bad = []
            for dom in sorted(expected_domains - set(found_domains)):
                b_bad.append(f"业务域文档未在总表登记: {dom}")
            for dom in sorted(set(found_domains) - expected_domains):
                b_bad.append(f"总表登记了不存在的域文档: {dom}")
            for dom in sorted(expected_domains & set(found_domains)):
                if not found_domains[dom]:
                    b_bad.append(f"总表行缺少模块目录前缀: {dom}")
            results.append(Result(
                "C14", "业务域总表与模块目录前缀映射",
                FAIL if b_bad else PASS,
                f"已核对 {len(expected_domains)} 个业务域",
                b_bad,
            ))

    # ---------- C15 UI 页面规范三节结构完整性 ----------
    if args.page_doc:
        page_paths = expand_doc_globs(repo_root, args.page_doc)
        if not page_paths:
            results.append(Result("C15", "UI 页面规范三节结构完整性", WARN, f"--page-doc 未匹配到文件: {args.page_doc}", []))
        else:
            p_bad = []
            for p_rel in page_paths:
                p_text = docs[p_rel].text if p_rel in docs else open(os.path.join(repo_root, p_rel), encoding="utf-8", errors="replace").read()
                headings = _H2_RE.findall(p_text)
                missing = [sec for sec in page_sections if not any(sec in h for h in headings)]
                if missing:
                    p_bad.append(f"{p_rel}: 缺少章节 {', '.join(missing)}")
            results.append(Result(
                "C15", f"UI 页面规范三节结构完整性（{len(page_sections)} 节）",
                FAIL if p_bad else PASS,
                f"已核对 {len(page_paths)} 份页面规范",
                p_bad,
            ))

    # ---------- 输出 ----------
    order = {FAIL: 0, WARN: 1, INFO: 2, SKIP: 3, PASS: 4}

    def sort_key(r):
        m = re.match(r"C(\d+)([a-z]?)", r.code)
        return (order[r.status], int(m.group(1)) if m else 99, m.group(2) if m else "")

    n_fail = sum(1 for r in results if r.status == FAIL)
    n_warn = sum(1 for r in results if r.status == WARN)

    if args.format == "json":
        print(json.dumps({
            "repo_root": repo_root,
            "docs": len(docs),
            "feat_total": len(defined),
            "checked_paths": len(checked_paths),
            "fail": n_fail,
            "warn": n_warn,
            "results": [{"code": r.code, "name": r.name, "status": r.status,
                         "summary": r.summary, "items": r.items} for r in results],
        }, ensure_ascii=False, indent=2))
    else:
        print("=" * 78)
        print(f"工程约束记忆索引校验  repo={repo_root}")
        print(f"文档 {len(docs)} 份 | FEAT {len(defined)} 个 | 校验路径/资产 {len(checked_paths)} 条")
        print("=" * 78)
        for r in sorted(results, key=sort_key):
            print(f"[{r.status:4}] {r.code:4} {r.name} — {r.summary}")
            items = r.items if args.verbose else r.items[:args.limit]
            for it in items:
                print(f"         · {it}")
            if not args.verbose and len(r.items) > args.limit:
                print(f"         … 另有 {len(r.items) - args.limit} 条（加 --verbose 查看全部）")
        print("-" * 78)
        print(f"FAIL={n_fail}  WARN={n_warn}  →  " + ("未通过" if n_fail or (args.warn_as_fail and n_warn) else "通过"))

    if n_fail or (args.warn_as_fail and n_warn):
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
