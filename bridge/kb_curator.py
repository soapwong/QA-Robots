#!/usr/bin/env python3
"""kb_curator.py: 经验沉淀蒸馏、Runbook 落盘与索引构建、全工作区提示词指纹缓存及知识库/领域包健康巡检。"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import sys
import threading
import types
from pathlib import Path
from typing import Any, Callable

_PKG_ROOT = str(Path(__file__).resolve().parent.parent)
_SCRIPT_DIR = str(Path(__file__).resolve().parent)
sys.path = [p for p in sys.path if p != _SCRIPT_DIR]
if _PKG_ROOT not in sys.path:
    sys.path.insert(0, _PKG_ROOT)

from bridge.alert_watcher import load_ledger  # noqa: E402
from bridge.domain import resolve_domain_dir  # noqa: E402
from bridge.im_ring_buffer import apply_deterministic_output_guardrails  # noqa: E402

SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,62}$")
SAFE_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")

UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
CN_ID_CARD_RE = re.compile(r"(?<![0-9A-Za-z])\d{17}[\dXx](?![0-9A-Za-z])")
CN_MOBILE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
QUERY_SECRET_RE = re.compile(
    r"((?:access_token|webhook_secret|secret|sign|token|password|passwd)\s*[:=]\s*)([^\s&\"'`,;]+)",
    re.IGNORECASE,
)
BEARER_SECRET_RE = re.compile(r"\bBearer\s+[A-Za-z0-9_.-]{12,}\b", re.IGNORECASE)
DING_SEC_RE = re.compile(r"\bSEC[0-9a-fA-F]{16,}\b")
STANDALONE_NUM_OR_LIMIT_RE = re.compile(
    r"(?P<meta>^(?:slug|source_audit_id|source_alert_id|updated_at)\s*:\s*[^\n]+)"
    r"|(?P<limit>\bLIMIT\s+\d+(?:\s*,\s*\d+|\s+OFFSET\s+\d+)?)"
    r"|(?<![A-Za-z0-9_])(?P<num>\d{6,})(?![A-Za-z0-9_])",
    re.IGNORECASE | re.MULTILINE,
)

VOLATILE_ALERT_COUNT_RE = re.compile(
    r"((?:累计命中|累计|昨日|今日|命中次数|total_hits|day_hits|hits)\s*[:：=]?\s*)\d+(\s*次)?",
    re.IGNORECASE,
)

REPO_PATH_EXTRACT_RE = re.compile(
    r"(?:bot-workspace/)?repos/([A-Za-z0-9._-]+)/([A-Za-z0-9._/-]+\.[A-Za-z0-9]{1,10})"
)
GENERIC_SOURCE_PATH_RE = re.compile(
    r"\b([A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9._/-]+\.(?:java|py|go|ts|tsx|js|jsx|kt|sql|xml|yml|yaml|json|md))\b"
)
FRONTMATTER_BLOCK_RE = re.compile(r"\A---\r?\n(.*?)\r?\n---\r?\n?(.*)\Z", re.DOTALL)

_FINGERPRINT_CACHE_LOCK = threading.Lock()
_FINGERPRINT_CACHE: dict[tuple[tuple[str, str, str, int, int], ...], str] = {}
_MAX_FINGERPRINT_CACHE_ENTRIES = 128


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
    tmp.write_text(content, encoding="utf-8")
    os.replace(tmp, path)


def _safe_read_json(path: Path, default: Any) -> Any:
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def _import_hook_registries() -> tuple[Any, Any]:
    """跨平台安全导入 FastTrackRegistry 与 PostActionRegistry（兼容 Windows 无 fcntl 环境）。"""
    try:
        from bridge.hooks import FastTrackRegistry, PostActionRegistry

        return FastTrackRegistry, PostActionRegistry
    except ModuleNotFoundError as exc:
        if exc.name != "fcntl" or "fcntl" in sys.modules:
            raise
        sys.modules["fcntl"] = types.SimpleNamespace(
            LOCK_SH=1,
            LOCK_EX=2,
            LOCK_NB=4,
            LOCK_UN=8,
            flock=lambda *_a, **_kw: None,
        )
        try:
            from bridge.hooks import FastTrackRegistry, PostActionRegistry

            return FastTrackRegistry, PostActionRegistry
        finally:
            sys.modules.pop("fcntl", None)


def sanitize_runbook_text(text: str) -> str:
    """确定性清洗 Runbook 文本：脱敏密钥、UUID、邮箱、身份证号、手机号及独立 6+ 位数字（保留 LIMIT 后数值）。"""
    raw = str(text or "")
    had_trailing_nl = raw.endswith("\n")
    cleaned = apply_deterministic_output_guardrails(raw)
    cleaned = QUERY_SECRET_RE.sub(r"\1[REDACTED_SECRET]", cleaned)
    cleaned = BEARER_SECRET_RE.sub("Bearer [REDACTED_SECRET]", cleaned)
    cleaned = DING_SEC_RE.sub("[REDACTED_SECRET]", cleaned)
    cleaned = UUID_RE.sub("<UUID>", cleaned)
    cleaned = EMAIL_RE.sub("<EMAIL>", cleaned)
    cleaned = CN_ID_CARD_RE.sub("<ID_CARD>", cleaned)
    cleaned = CN_MOBILE_RE.sub("<PHONE>", cleaned)

    def _replace_num(match: re.Match[str]) -> str:
        if match.group("meta") is not None:
            return match.group("meta")
        if match.group("limit") is not None:
            return match.group("limit")
        return "<ID>"

    cleaned = STANDALONE_NUM_OR_LIMIT_RE.sub(_replace_num, cleaned)
    if had_trailing_nl and cleaned and not cleaned.endswith("\n"):
        cleaned += "\n"
    return cleaned


def _iter_markdown_files(root_dir: Path) -> list[tuple[str, Path, int, int]]:
    """递归收集目录下的 .md 文件（支持软链目录并防环），返回按相对路径排序的 (rel_posix, path, mtime_ns, size)。"""
    if not root_dir.exists() or not root_dir.is_dir():
        return []
    collected: list[tuple[str, Path, int, int]] = []
    visited_dirs: set[str] = set()

    for cur_root, dirs, files in os.walk(root_dir, followlinks=True):
        cur_path = Path(cur_root)
        try:
            resolved_dir = str(cur_path.resolve())
        except OSError:
            continue
        if resolved_dir in visited_dirs:
            dirs[:] = []
            continue
        visited_dirs.add(resolved_dir)
        dirs[:] = sorted(d for d in dirs if not d.startswith(".") and d != "__pycache__")

        for fname in sorted(files):
            if fname.startswith(".") or not fname.lower().endswith(".md"):
                continue
            fpath = cur_path / fname
            try:
                st = fpath.stat()
                rel_posix = fpath.relative_to(root_dir).as_posix()
            except OSError:
                continue
            collected.append((rel_posix, fpath, int(st.st_mtime_ns), int(st.st_size)))

    collected.sort(key=lambda item: item[0])
    return collected


def _normalize_active_alerts_for_hash(raw_bytes: bytes) -> bytes:
    text = raw_bytes.decode("utf-8", errors="replace")
    normalized = VOLATILE_ALERT_COUNT_RE.sub(r"\1<N>\2", text)
    return normalized.encode("utf-8")


def compute_workspace_prompt_fingerprint(
    claude_md_path: Path,
    *,
    workspace_dir: Path | None = None,
    cfg: dict[str, Any] | None = None,
    bot_root: Path | None = None,
) -> str:
    """计算全工作区提示词与知识库指纹（带 mtime_ns+size 内存缓存，未变更零磁盘重读）。"""
    target = Path(claude_md_path)
    if not target.is_file():
        return ""

    ws_dir = Path(workspace_dir) if workspace_dir is not None else target.parent
    effective_bot_root = Path(bot_root).resolve() if bot_root is not None else ws_dir.resolve().parent

    try:
        claude_stat = target.stat()
    except OSError:
        return ""

    entries: list[tuple[str, str, Path, int, int]] = [
        ("claude_md", "CLAUDE.md", target, int(claude_stat.st_mtime_ns), int(claude_stat.st_size))
    ]

    skills_dir = ws_dir / "skills"
    for rel, fpath, mtime_ns, size in _iter_markdown_files(skills_dir):
        entries.append(("skills", rel, fpath, mtime_ns, size))

    ws_kb_dir = ws_dir / "kb"
    ws_kb_resolved: Path | None = None
    if ws_kb_dir.exists():
        try:
            ws_kb_resolved = ws_kb_dir.resolve()
        except OSError:
            ws_kb_resolved = None
    for rel, fpath, mtime_ns, size in _iter_markdown_files(ws_kb_dir):
        entries.append(("kb", rel, fpath, mtime_ns, size))

    raw_kb_source = str((cfg or {}).get("kb_source") or "").strip() if isinstance(cfg, dict) else ""
    if raw_kb_source:
        kb_src = Path(raw_kb_source).expanduser()
        if not kb_src.is_absolute():
            kb_src = (effective_bot_root / kb_src).resolve()
        else:
            kb_src = kb_src.resolve()
        same_as_ws_kb = False
        if ws_kb_resolved is not None:
            same_as_ws_kb = kb_src == ws_kb_resolved or kb_src.is_relative_to(ws_kb_resolved)
        if not same_as_ws_kb and kb_src.exists():
            if kb_src.is_file() and kb_src.suffix.lower() == ".md":
                try:
                    st = kb_src.stat()
                    entries.append(("kb_source", kb_src.name, kb_src, int(st.st_mtime_ns), int(st.st_size)))
                except OSError:
                    pass
            elif kb_src.is_dir():
                for rel, fpath, mtime_ns, size in _iter_markdown_files(kb_src):
                    entries.append(("kb_source", rel, fpath, mtime_ns, size))

    dom_dir = resolve_domain_dir(cfg, bot_root=effective_bot_root)
    if dom_dir is not None:
        dom_json = dom_dir / "domain.json"
        if dom_json.is_file():
            try:
                dom_stat = dom_json.stat()
                entries.append(("domain", "domain.json", dom_json, int(dom_stat.st_mtime_ns), int(dom_stat.st_size)))
            except OSError:
                pass

    cache_key = tuple((sec, rel, str(fp), mtime_ns, size) for sec, rel, fp, mtime_ns, size in entries)
    with _FINGERPRINT_CACHE_LOCK:
        cached = _FINGERPRINT_CACHE.get(cache_key)
        if cached is not None:
            return cached

    h = hashlib.sha256()
    try:
        for idx, (sec, rel, fp, _mtime_ns, _size) in enumerate(entries):
            raw_bytes = fp.read_bytes()
            if idx == 0:
                h.update(raw_bytes)
                continue
            if sec == "kb" and rel == "_auto/active-alerts.md":
                raw_bytes = _normalize_active_alerts_for_hash(raw_bytes)
            h.update(f"\n--{sec}:{rel}--\n".encode("utf-8"))
            h.update(raw_bytes)
    except OSError:
        return ""

    digest = h.hexdigest()[:12]
    with _FINGERPRINT_CACHE_LOCK:
        if len(_FINGERPRINT_CACHE) >= _MAX_FINGERPRINT_CACHE_ENTRIES:
            _FINGERPRINT_CACHE.clear()
        _FINGERPRINT_CACHE[cache_key] = digest
    return digest


def _unquote_yaml_scalar(val: str) -> str:
    s = val.strip()
    if len(s) >= 2 and ((s[0] == '"' and s[-1] == '"') or (s[0] == "'" and s[-1] == "'")):
        if s[0] == '"':
            try:
                loaded = json.loads(s)
                if isinstance(loaded, str):
                    return loaded
            except Exception:
                pass
        return s[1:-1]
    return s


def _parse_yaml_frontmatter(markdown: str) -> tuple[dict[str, Any], str]:
    """轻量级 YAML Frontmatter 解析器（零第三方依赖，支持 JSON 行内列表与 `- item` 块级列表）。"""
    m = FRONTMATTER_BLOCK_RE.match(str(markdown or ""))
    if not m:
        return {}, str(markdown or "")

    fm_text, body = m.group(1), m.group(2)
    meta: dict[str, Any] = {}
    current_list_key: str | None = None

    for raw_line in fm_text.splitlines():
        stripped = raw_line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith("- ") and current_list_key is not None:
            item_val = _unquote_yaml_scalar(stripped[2:])
            if item_val:
                meta.setdefault(current_list_key, []).append(item_val)
            continue

        if ":" not in raw_line:
            current_list_key = None
            continue

        key_part, val_part = raw_line.split(":", 1)
        key = key_part.strip()
        val_str = val_part.strip()
        if not key:
            current_list_key = None
            continue

        if not val_str:
            meta[key] = []
            current_list_key = key
            continue

        current_list_key = None
        if val_str.startswith("[") and val_str.endswith("]"):
            try:
                parsed_list = json.loads(val_str)
                if isinstance(parsed_list, list):
                    meta[key] = [str(x).strip() for x in parsed_list if str(x).strip()]
                    continue
            except Exception:
                inner = val_str[1:-1].strip()
                meta[key] = [_unquote_yaml_scalar(p) for p in inner.split(",") if _unquote_yaml_scalar(p)] if inner else []
                continue

        meta[key] = _unquote_yaml_scalar(val_str)

    return meta, body


def _render_yaml_frontmatter(meta: dict[str, Any]) -> str:
    slug = str(meta.get("slug") or "").strip()
    title = str(meta.get("title") or slug).strip()
    cues = [str(x).strip() for x in (meta.get("cues") or []) if str(x).strip()]
    repos = [str(x).strip() for x in (meta.get("repos") or []) if str(x).strip()]
    referenced_paths = [str(x).strip() for x in (meta.get("referenced_paths") or []) if str(x).strip()]
    source_audit_id = str(meta.get("source_audit_id") or "").strip()
    updated_at = str(meta.get("updated_at") or dt.datetime.now().isoformat(timespec="seconds")).strip()

    lines = [
        "---",
        f"slug: {slug}",
        f"title: {json.dumps(title, ensure_ascii=False)}",
        f"cues: {json.dumps(cues, ensure_ascii=False)}",
        f"repos: {json.dumps(repos, ensure_ascii=False)}",
        f"referenced_paths: {json.dumps(referenced_paths, ensure_ascii=False)}",
        f"source_audit_id: {json.dumps(source_audit_id, ensure_ascii=False)}",
        f"updated_at: {json.dumps(updated_at, ensure_ascii=False)}",
        "---",
    ]
    return "\n".join(lines)


def _coerce_valid_slug(candidate: str, *, fallback_seed: str = "") -> str:
    raw = str(candidate or "").strip().lower()
    ascii_slug = re.sub(r"[^a-z0-9_-]+", "-", raw)
    ascii_slug = re.sub(r"-{2,}", "-", ascii_slug).strip("_-")
    if ascii_slug and not ascii_slug[0].isalnum():
        ascii_slug = "rb-" + ascii_slug
    if len(ascii_slug) > 63:
        ascii_slug = ascii_slug[:63].rstrip("_-")
    if SLUG_RE.match(ascii_slug):
        return ascii_slug

    seed = (fallback_seed or raw or "runbook").encode("utf-8")
    short_hash = hashlib.sha1(seed).hexdigest()[:10]
    prefix = ascii_slug if (ascii_slug and ascii_slug[0].isalnum()) else "runbook"
    built = f"{prefix}-{short_hash}"[:63].rstrip("_-")
    if not SLUG_RE.match(built):
        built = f"runbook-{short_hash}"
    return built


def _collect_ok_sql_templates(bot_root: Path, task_id: str) -> list[str]:
    clean_tid = str(task_id or "").strip()
    if not clean_tid:
        return []
    logs_dir = bot_root / "runtime" / "logs"
    if not logs_dir.is_dir():
        return []

    sql_files = sorted(logs_dir.glob("sql-*.jsonl"), key=lambda p: p.name, reverse=True)[:10]
    matched_entries: list[dict[str, Any]] = []
    for log_file in sql_files:
        try:
            lines = log_file.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        file_entries: list[dict[str, Any]] = []
        for raw_line in lines:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line)
            except Exception:
                continue
            if not isinstance(obj, dict):
                continue
            if str(obj.get("task_id") or "").strip() != clean_tid:
                continue
            if str(obj.get("status") or "").strip().lower() != "ok":
                continue
            file_entries.append(obj)
        matched_entries.extend(file_entries)

    templates: list[str] = []
    seen: set[str] = set()
    for obj in matched_entries:
        raw_sql = str(obj.get("sql") or "").strip()
        if not raw_sql:
            continue
        sanitized_sql = sanitize_runbook_text(raw_sql)
        schema = str(obj.get("schema") or "").strip()
        env = str(obj.get("env") or "").strip()
        header = f"-- env={env} schema={schema}\n" if (env or schema) else ""
        formatted = f"{header}{sanitized_sql}".strip()
        if formatted not in seen:
            seen.add(formatted)
            templates.append(formatted)
    return templates


def _extract_repos_and_paths(bot_root: Path, texts: list[str], *, hint_repo: str = "") -> tuple[list[str], list[str]]:
    repos_root = bot_root / "bot-workspace" / "repos"
    known_repos: set[str] = set()
    if repos_root.is_dir():
        try:
            known_repos = {p.name for p in repos_root.iterdir() if p.is_dir() and not p.name.startswith(".")}
        except OSError:
            known_repos = set()

    repos: list[str] = []
    ref_paths: list[str] = []
    clean_hint = str(hint_repo or "").strip()
    if clean_hint:
        repos.append(clean_hint)

    combined = "\n".join(str(t or "") for t in texts if t)
    for m in REPO_PATH_EXTRACT_RE.finditer(combined):
        repo_name, sub_path = m.group(1).strip(), m.group(2).strip().lstrip("/")
        if repo_name and repo_name not in repos:
            repos.append(repo_name)
        norm_path = f"{repo_name}/{sub_path}"
        if norm_path not in ref_paths:
            ref_paths.append(norm_path)

    for m in GENERIC_SOURCE_PATH_RE.finditer(combined):
        cand = m.group(1).strip().lstrip("/")
        if cand.startswith("bot-workspace/repos/"):
            cand = cand[len("bot-workspace/repos/") :]
        elif cand.startswith("repos/"):
            cand = cand[len("repos/") :]
        parts = cand.split("/", 1)
        if len(parts) != 2:
            continue
        first_seg, rest = parts[0], parts[1]
        if first_seg in ("skills", "kb", "runtime", "bridge", "tools", "tests"):
            continue
        if first_seg in known_repos or first_seg == clean_hint or "-" in first_seg or first_seg.endswith("service"):
            if first_seg not in repos:
                repos.append(first_seg)
            norm = f"{first_seg}/{rest}"
            if norm not in ref_paths:
                ref_paths.append(norm)

    return repos, ref_paths


def _extract_json_dict(raw_text: str) -> dict[str, Any] | None:
    clean = str(raw_text or "").strip()
    if not clean:
        return None
    fenced = re.search(r"```(?:json)?\s*(\{.*?\})\s*```", clean, re.DOTALL)
    candidates = [fenced.group(1)] if fenced else []
    start = clean.find("{")
    end = clean.rfind("}")
    if start != -1 and end != -1 and end > start:
        candidates.append(clean[start : end + 1])
    for cand in candidates:
        try:
            parsed = json.loads(cand)
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            continue
    return None


def _derive_default_cues(question: str, error_template: str, app_name: str, repos: list[str]) -> list[str]:
    cues: list[str] = []
    for base in (app_name, *(repos[:2])):
        clean_b = sanitize_runbook_text(str(base or "")).strip()
        if clean_b and clean_b not in cues:
            cues.append(clean_b)
    for token in re.findall(r"[A-Za-z][A-Za-z0-9_.-]{3,40}|[\u4e00-\u9fff]{2,12}", f"{question}\n{error_template}"):
        if token.upper() in {"SELECT", "WHERE", "LIMIT", "FROM", "ERROR", "INFO", "WARN", "UUID", "PHONE", "EMAIL"}:
            continue
        clean_tok = sanitize_runbook_text(token).strip()
        if clean_tok and not clean_tok.startswith("<") and clean_tok not in cues:
            cues.append(clean_tok)
        if len(cues) >= 6:
            break
    return cues or ["线上排障"]


def distill_runbook_from_records(
    *,
    bot_root: Path,
    audit_id: str = "",
    alert_id: str = "",
    final_reply: str = "",
    llm_runner: Callable[[str], str] | None = None,
) -> dict[str, Any]:
    """从问答审计记录和/或告警台账（结合人工纠偏回复与成功 SQL 日志）蒸馏结构化脱敏 Runbook。"""
    root = Path(bot_root).resolve()
    clean_audit_id = str(audit_id or "").strip()
    clean_alert_id = str(alert_id or "").strip()
    clean_final_reply = str(final_reply or "").strip()

    if not clean_audit_id and not clean_alert_id and not clean_final_reply:
        raise ValueError("audit_id、alert_id 与 final_reply 不能同时为空")

    audit_record: dict[str, Any] = {}
    if clean_audit_id:
        if not SAFE_ID_RE.match(clean_audit_id):
            raise ValueError(f"非法 audit_id: {clean_audit_id}")
        audit_dir = (root / "runtime" / "audit").resolve()
        audit_path = (audit_dir / f"{clean_audit_id}.json").resolve()
        if not audit_path.is_relative_to(audit_dir) or not audit_path.is_file():
            raise FileNotFoundError(f"未找到审计记录: {clean_audit_id}")
        loaded_audit = _safe_read_json(audit_path, None)
        if not isinstance(loaded_audit, dict):
            raise ValueError(f"审计记录格式损坏: {clean_audit_id}")
        audit_record = loaded_audit

    alert_item: dict[str, Any] = {}
    if clean_alert_id:
        if not SAFE_ID_RE.match(clean_alert_id):
            raise ValueError(f"非法 alert_id: {clean_alert_id}")
        ledger = load_ledger(root)
        found = (ledger.get("items") or {}).get(clean_alert_id)
        if not isinstance(found, dict):
            raise ValueError(f"未找到告警记录: {clean_alert_id}")
        alert_item = found
        if not audit_record:
            linked_aid = str((alert_item.get("investigation") or {}).get("audit_id") or "").strip()
            if linked_aid and SAFE_ID_RE.match(linked_aid):
                linked_path = (root / "runtime" / "audit" / f"{linked_aid}.json").resolve()
                maybe_audit = _safe_read_json(linked_path, None)
                if isinstance(maybe_audit, dict):
                    audit_record = maybe_audit

    task_id = str(audit_record.get("task_id") or "").strip()
    ok_sql_templates = _collect_ok_sql_templates(root, task_id)

    raw_question = str(audit_record.get("question") or "").strip()
    raw_orig_result = str(audit_record.get("result") or "").strip()
    alert_inv = alert_item.get("investigation") if isinstance(alert_item.get("investigation"), dict) else {}
    raw_alert_error = str(alert_item.get("error_template") or "").strip()
    raw_alert_summary = str(alert_inv.get("summary") or "").strip()
    raw_alert_detail = str(alert_inv.get("detail") or "").strip()
    raw_alert_note = str(alert_item.get("note") or "").strip()
    app_name = str(alert_item.get("app_name") or "").strip()
    hint_repo = str(alert_item.get("repo") or "").strip()

    repos, referenced_paths = _extract_repos_and_paths(
        root,
        [clean_final_reply, raw_orig_result, raw_alert_detail, raw_question],
        hint_repo=hint_repo,
    )

    sanitized_question = sanitize_runbook_text(raw_question)
    sanitized_orig = sanitize_runbook_text(raw_orig_result)
    sanitized_final = sanitize_runbook_text(clean_final_reply)
    sanitized_alert_error = sanitize_runbook_text(raw_alert_error)
    sanitized_alert_summary = sanitize_runbook_text(raw_alert_summary)
    sanitized_alert_detail = sanitize_runbook_text(raw_alert_detail)
    sanitized_alert_note = sanitize_runbook_text(raw_alert_note)

    has_correction = bool(sanitized_final and sanitized_orig and sanitized_final != sanitized_orig)
    updated_at = dt.datetime.now().isoformat(timespec="seconds")

    llm_parsed: dict[str, Any] | None = None
    if llm_runner is not None:
        correction_block = (
            f"【原始机器草稿（存在偏差，仅供参考对比）】\n{sanitized_orig}\n\n"
            f"【人工纠偏后最终权威回复（以此为准）】\n{sanitized_final}"
            if has_correction
            else f"【核实结论】\n{sanitized_final or sanitized_orig or sanitized_alert_detail or sanitized_alert_summary}"
        )
        sql_block = "\n\n".join(ok_sql_templates) if ok_sql_templates else "（无只读 SQL 调用）"
        distill_prompt = (
            "请将以下已脱敏的线上排障记录蒸馏为可复用的标准只读排障 Runbook JSON。\n"
            "要求输出严格 JSON 对象，字段包含：slug, title, cues (字符串数组), repos (字符串数组), "
            "referenced_paths (字符串数组), markdown (包含 `## 症状与触发条件`、`## 标准只读核查路径`、`## 业务口径与纠偏结论` 三节正文)。\n"
            "注意：严禁编造未出现的表名或代码路径；若存在人工纠偏，必须以人工纠偏后权威回复为准，并指出原草稿误区；只保留成功的只读 SQL 模板。\n\n"
            f"【提问/告警症状】\n{sanitized_question or sanitized_alert_error}\n\n"
            f"【关联应用/仓库】\napp={app_name or '未知'} repos={', '.join(repos) or '无'} paths={', '.join(referenced_paths) or '无'}\n\n"
            f"【验证通过的只读 SQL 模板】\n{sql_block}\n\n"
            f"{correction_block}\n"
        )
        try:
            llm_raw = llm_runner(distill_prompt)
            cand_dict = _extract_json_dict(llm_raw)
            if isinstance(cand_dict, dict) and (cand_dict.get("markdown") or cand_dict.get("title")):
                llm_parsed = cand_dict
        except Exception:
            llm_parsed = None

    fallback_seed = "|".join([clean_audit_id, clean_alert_id, app_name, sanitized_question[:80], sanitized_alert_error[:80]])
    default_slug_hint = "-".join(p for p in [app_name or (repos[0] if repos else ""), clean_alert_id or clean_audit_id[:12]] if p)

    if llm_parsed is not None:
        slug = _coerce_valid_slug(str(llm_parsed.get("slug") or default_slug_hint), fallback_seed=fallback_seed)
        raw_title = str(llm_parsed.get("title") or "").strip()
        title = sanitize_runbook_text(raw_title) if raw_title else sanitize_runbook_text(
            sanitized_question[:48] or sanitized_alert_summary[:48] or f"{app_name or '业务'}排障手册"
        )
        raw_cues = llm_parsed.get("cues") if isinstance(llm_parsed.get("cues"), list) else []
        cues = [sanitize_runbook_text(str(c)).strip() for c in raw_cues if sanitize_runbook_text(str(c)).strip()]
        if not cues:
            cues = _derive_default_cues(sanitized_question, sanitized_alert_error, app_name, repos)
        raw_repos = llm_parsed.get("repos") if isinstance(llm_parsed.get("repos"), list) else repos
        clean_repos = [sanitize_runbook_text(str(r)).strip() for r in raw_repos if sanitize_runbook_text(str(r)).strip()]
        raw_paths = llm_parsed.get("referenced_paths") if isinstance(llm_parsed.get("referenced_paths"), list) else referenced_paths
        clean_paths = [sanitize_runbook_text(str(p)).strip() for p in raw_paths if sanitize_runbook_text(str(p)).strip()]
        _, llm_body = _parse_yaml_frontmatter(str(llm_parsed.get("markdown") or "").strip())
        body_md = sanitize_runbook_text(llm_body).strip()
    else:
        slug = _coerce_valid_slug(default_slug_hint, fallback_seed=fallback_seed)
        base_title = (
            sanitized_alert_summary
            or (sanitized_question.splitlines()[0] if sanitized_question else "")
            or sanitized_alert_error[:48]
            or f"{app_name or '线上问题'}排障经验卡"
        )
        title = sanitize_runbook_text(base_title).strip()[:72]
        cues = _derive_default_cues(sanitized_question, sanitized_alert_error, app_name, repos)
        clean_repos = [sanitize_runbook_text(r).strip() for r in repos if sanitize_runbook_text(r).strip()]
        clean_paths = [sanitize_runbook_text(p).strip() for p in referenced_paths if sanitize_runbook_text(p).strip()]

        symptom_lines: list[str] = []
        if app_name:
            symptom_lines.append(f"- **关联应用**: `{sanitize_runbook_text(app_name)}`")
        if sanitized_question:
            symptom_lines.append(f"- **典型提问/现象**: {sanitized_question}")
        if sanitized_alert_error:
            symptom_lines.append(f"- **告警报错模板**: `{sanitized_alert_error}`")
        if cues:
            symptom_lines.append(f"- **检索关键词**: {', '.join(f'`{c}`' for c in cues)}")
        if not symptom_lines:
            symptom_lines.append("- **典型现象**: 线上业务查询或告警排障。")

        path_lines: list[str] = []
        if clean_paths:
            path_lines.append("- **核查源码路径**:")
            for p in clean_paths:
                path_lines.append(f"  - `{p}`")
        elif clean_repos:
            path_lines.append(f"- **关联代码仓库**: {', '.join(f'`{r}`' for r in clean_repos)}")
        if ok_sql_templates:
            path_lines.append("- **标准只读 SQL 模板（已剔除被拦截的慢查/全表扫描弯路）**:")
            path_lines.append("```sql")
            path_lines.append("\n\n".join(ok_sql_templates))
            path_lines.append("```")
        if not path_lines:
            path_lines.append("- 结合应用源码仓库与只读日志/数据库按主键或索引字段精准核查。")

        conclusion_lines: list[str] = []
        if has_correction:
            conclusion_lines.append(f"- **人工纠偏后权威结论**:\n{sanitized_final}")
            conclusion_lines.append(f"- **原草稿偏差对照（勿再踩坑）**:\n{sanitized_orig}")
        else:
            authoritative = (
                sanitized_final
                or sanitized_orig
                or sanitized_alert_note
                or sanitized_alert_detail
                or sanitized_alert_summary
                or "待补充业务结论"
            )
            conclusion_lines.append(authoritative)
        if sanitized_alert_note and sanitized_alert_note not in "\n".join(conclusion_lines):
            conclusion_lines.append(f"- **值班备注**: {sanitized_alert_note}")

        body_md = "\n\n".join(
            [
                f"# {title}",
                "## 症状与触发条件\n" + "\n".join(symptom_lines),
                "## 标准只读核查路径\n" + "\n".join(path_lines),
                "## 业务口径与纠偏结论\n" + "\n".join(conclusion_lines),
            ]
        )

    frontmatter = _render_yaml_frontmatter(
        {
            "slug": slug,
            "title": title,
            "cues": cues,
            "repos": clean_repos,
            "referenced_paths": clean_paths,
            "source_audit_id": clean_audit_id,
            "updated_at": updated_at,
        }
    )
    full_markdown = sanitize_runbook_text(f"{frontmatter}\n\n{body_md.strip()}\n")

    return {
        "slug": slug,
        "title": title,
        "cues": cues,
        "repos": clean_repos,
        "referenced_paths": clean_paths,
        "markdown": full_markdown,
        "source_audit_id": clean_audit_id,
        "source_alert_id": clean_alert_id,
    }


def _rebuild_kb_index(kb_dir: Path) -> Path:
    runbooks_dir = kb_dir / "runbooks"
    index_path = kb_dir / "INDEX.md"
    entries: list[dict[str, Any]] = []

    if runbooks_dir.is_dir():
        for rb_file in sorted(runbooks_dir.glob("*.md"), key=lambda p: p.name):
            if rb_file.name.startswith("."):
                continue
            try:
                raw_md = rb_file.read_text(encoding="utf-8")
            except OSError:
                continue
            meta, body = _parse_yaml_frontmatter(raw_md)
            slug = str(meta.get("slug") or rb_file.stem).strip()
            title = str(meta.get("title") or "").strip()
            if not title:
                for line in body.splitlines():
                    s = line.strip()
                    if s.startswith("#"):
                        title = s.lstrip("#").strip()
                        break
            title = title or slug
            raw_cues = meta.get("cues")
            cues = [str(c).strip() for c in raw_cues if str(c).strip()] if isinstance(raw_cues, list) else []
            rel_path = rb_file.relative_to(kb_dir).as_posix()
            entries.append({"slug": slug, "title": title, "cues": cues, "rel_path": rel_path})

    lines: list[str] = [
        "# 业务排障知识库索引（Runbooks Index）",
        "",
        "> 本索引由 `kb_curator` 自动构建；排查相关症状时请优先按触发词定位并按需 Read 对应 Runbook。",
        "",
    ]
    if not entries:
        lines.append("当前暂无已沉淀的 Runbook。")
    else:
        lines.extend(
            [
                "| Slug | 标题 | 触发关键词 (Cues) | 相对路径 |",
                "| --- | --- | --- | --- |",
            ]
        )
        for it in entries:
            cues_str = "、".join(it["cues"]) if it["cues"] else "-"
            safe_title = str(it["title"]).replace("|", "\\|")
            safe_cues = cues_str.replace("|", "\\|")
            lines.append(f"| `{it['slug']}` | {safe_title} | {safe_cues} | `{it['rel_path']}` |")

    _atomic_write_text(index_path, "\n".join(lines) + "\n")
    return index_path


def commit_runbook(
    *,
    bot_root: Path,
    slug: str,
    markdown: str,
    title: str = "",
    cues: list[str] | None = None,
    referenced_paths: list[str] | None = None,
) -> dict[str, Any]:
    """校验 slug 与落盘边界，脱敏并原子写入 Runbook，同时全量重建 bot-workspace/kb/INDEX.md。"""
    clean_slug = str(slug or "").strip()
    if not SLUG_RE.match(clean_slug):
        raise ValueError(f"非法 Runbook slug（需匹配 ^[a-z0-9][a-z0-9_-]{{1,62}}$）: {slug!r}")

    root = Path(bot_root).resolve()
    kb_dir = (root / "bot-workspace" / "kb").resolve()
    runbooks_dir = (kb_dir / "runbooks").resolve()
    out_path = (runbooks_dir / f"{clean_slug}.md").resolve()
    if out_path.parent != runbooks_dir or not out_path.is_relative_to(runbooks_dir):
        raise ValueError(f"Runbook 路径越界: {out_path}")

    sanitized_input = sanitize_runbook_text(str(markdown or ""))
    meta, body = _parse_yaml_frontmatter(sanitized_input)

    effective_title = sanitize_runbook_text(title).strip() if str(title or "").strip() else str(meta.get("title") or "").strip()
    if not effective_title:
        for line in body.splitlines():
            s = line.strip()
            if s.startswith("#"):
                effective_title = s.lstrip("#").strip()
                break
    effective_title = effective_title or clean_slug

    if cues is not None:
        effective_cues = [sanitize_runbook_text(str(c)).strip() for c in cues if sanitize_runbook_text(str(c)).strip()]
    elif isinstance(meta.get("cues"), list):
        effective_cues = [sanitize_runbook_text(str(c)).strip() for c in meta["cues"] if sanitize_runbook_text(str(c)).strip()]
    else:
        effective_cues = []

    if referenced_paths is not None:
        effective_paths = [
            sanitize_runbook_text(str(p)).strip()
            for p in referenced_paths
            if sanitize_runbook_text(str(p)).strip()
        ]
    elif isinstance(meta.get("referenced_paths"), list):
        effective_paths = [
            sanitize_runbook_text(str(p)).strip()
            for p in meta["referenced_paths"]
            if sanitize_runbook_text(str(p)).strip()
        ]
    else:
        effective_paths = []

    raw_repos = meta.get("repos") if isinstance(meta.get("repos"), list) else []
    effective_repos = [sanitize_runbook_text(str(r)).strip() for r in raw_repos if sanitize_runbook_text(str(r)).strip()]

    frontmatter = _render_yaml_frontmatter(
        {
            "slug": clean_slug,
            "title": effective_title,
            "cues": effective_cues,
            "repos": effective_repos,
            "referenced_paths": effective_paths,
            "source_audit_id": str(meta.get("source_audit_id") or ""),
            "updated_at": str(meta.get("updated_at") or dt.datetime.now().isoformat(timespec="seconds")),
        }
    )
    clean_body = sanitize_runbook_text(body).strip()
    if not clean_body:
        clean_body = f"# {effective_title}"
    final_md = sanitize_runbook_text(f"{frontmatter}\n\n{clean_body}\n")
    if not final_md.endswith("\n"):
        final_md += "\n"

    _atomic_write_text(out_path, final_md)
    index_path = _rebuild_kb_index(kb_dir)
    return {
        "ok": True,
        "slug": clean_slug,
        "path": str(out_path),
        "index_path": str(index_path),
    }


def _normalize_repo_ref_path(raw_ref: str) -> tuple[str, str] | None:
    clean = str(raw_ref or "").strip().replace("\\", "/").lstrip("/")
    if not clean:
        return None
    clean = re.sub(r"(?:#L\d+(?:-L?\d+)?|:\d+(?:-\d+)?)$", "", clean)
    if clean.startswith("bot-workspace/repos/"):
        clean = clean[len("bot-workspace/repos/") :]
    elif clean.startswith("repos/"):
        clean = clean[len("repos/") :]
    parts = clean.split("/", 1)
    if len(parts) != 2 or not parts[0].strip() or not parts[1].strip():
        return None
    return parts[0].strip(), parts[1].strip()


def check_kb_and_domain_health(
    bot_root: Path,
    cfg: dict[str, Any] | None = None,
) -> list[str]:
    """巡检 Domain Pack JSON/插件加载健康度与 Runbook 引用源码路径有效性，返回人类可读问题列表。"""
    root = Path(bot_root).resolve()
    active_cfg = cfg if isinstance(cfg, dict) else _safe_read_json(root / "config.json", {})
    if not isinstance(active_cfg, dict):
        active_cfg = {}

    issues: list[str] = []

    raw_dom = (os.environ.get("QABOT_DOMAIN_DIR") or "").strip() or str(active_cfg.get("domain_dir") or "").strip()
    dom_dir: Path | None = None
    if raw_dom:
        cand_dom = Path(raw_dom).expanduser()
        cand_dom = (root / cand_dom).resolve() if not cand_dom.is_absolute() else cand_dom.resolve()
        if not cand_dom.exists() or not cand_dom.is_dir():
            issues.append(f"配置的 domain_dir 目录不存在: {cand_dom}")
        else:
            dom_dir = cand_dom
    else:
        dom_dir = resolve_domain_dir(active_cfg, bot_root=root)

    if dom_dir is not None:
        dom_json = dom_dir / "domain.json"
        if dom_json.exists():
            try:
                parsed_dom = json.loads(dom_json.read_text(encoding="utf-8"))
                if not isinstance(parsed_dom, dict):
                    issues.append(f"domain.json 顶层结构必须为 JSON 对象: {dom_json}")
            except Exception as exc:
                issues.append(f"domain.json JSON 语法错误 ({dom_json}): {exc}")

        try:
            ft_cls, pa_cls = _import_hook_registries()
            hook_errors: list[str] = []
            ft_loader = getattr(ft_cls, "load_from_domain_dir", ft_cls.from_domain_dir)
            pa_loader = getattr(pa_cls, "load_from_domain_dir", pa_cls.from_domain_dir)
            try:
                ft_loader(dom_dir, log_fn=hook_errors.append)
            except Exception as exc:
                issues.append(f"FastTrack 插件加载异常 ({dom_dir / 'fast_tracks'}): {exc}")
            try:
                pa_loader(dom_dir, log_fn=hook_errors.append)
            except Exception as exc:
                issues.append(f"PostAction 插件加载异常 ({dom_dir / 'post_actions'}): {exc}")
            for err_line in hook_errors:
                issues.append(f"Domain 插件加载失败: {err_line}")
        except Exception as exc:
            issues.append(f"无法初始化 Domain 插件注册表: {exc}")

    runbooks_dir = root / "bot-workspace" / "kb" / "runbooks"
    repos_root = root / "bot-workspace" / "repos"
    if runbooks_dir.is_dir():
        for rb_file in sorted(runbooks_dir.glob("*.md"), key=lambda p: p.name):
            if rb_file.name.startswith("."):
                continue
            try:
                raw_md = rb_file.read_text(encoding="utf-8")
            except OSError as exc:
                issues.append(f"Runbook 读取失败 ({rb_file.name}): {exc}")
                continue
            meta, _body = _parse_yaml_frontmatter(raw_md)
            ref_paths = meta.get("referenced_paths")
            if not isinstance(ref_paths, list):
                continue
            for raw_ref in ref_paths:
                parsed_ref = _normalize_repo_ref_path(str(raw_ref or ""))
                if parsed_ref is None:
                    continue
                repo_name, sub_path = parsed_ref
                repo_dir = repos_root / repo_name
                if not repo_dir.is_dir():
                    continue
                repo_resolved = repo_dir.resolve()
                target_file = (repo_resolved / sub_path).resolve()
                if not target_file.is_relative_to(repo_resolved) or not target_file.exists():
                    issues.append(f"Runbook {rb_file.name} 引用的源码路径已失效或不存在: {raw_ref}")

    return issues
