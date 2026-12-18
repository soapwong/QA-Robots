#!/usr/bin/env python3
"""alert_watcher.py: 告警群定时拉取、指纹去重、只读自动排查与 Webhook 汇总通知。"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]
import hashlib
import hmac
import html
import importlib.util
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterator

DEFAULT_BOT_ROOT = Path(os.environ.get("QABOT_ROOT") or Path(__file__).resolve().parent.parent).resolve()
_PKG_ROOT = str(Path(__file__).resolve().parent.parent)
_SCRIPT_DIR = str(Path(__file__).resolve().parent)
sys.path = [p for p in sys.path if p != _SCRIPT_DIR]
if _PKG_ROOT not in sys.path:
    sys.path.insert(0, _PKG_ROOT)

from bridge.im_ring_buffer import apply_deterministic_output_guardrails  # noqa: E402

MAX_RUNS_HISTORY = 60
MAX_SAMPLE_MESSAGES = 5
MAX_SAMPLE_TRACE_IDS = 5
MAX_MARKDOWN_CHARS = 3500
DEFAULT_RETRY_COOLDOWN_SEC = 900
DEFAULT_SCHEDULE_INTERVAL_SEC = 30

HTML_TAG_RE = re.compile(r"<[^>]+>")
FIELD_HEADER_RE = re.compile(r"^#{1,6}\s*\[([^\]]+)\]\s*[:：]\s*(.*)$")
LOG_LINK_RE = re.compile(r"\[查看日志\]\((https?://[^)\s]+)\)")
UUID_RE = re.compile(r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
DATETIME_RE = re.compile(r"\b20\d{2}[-/]\d{2}[-/]\d{2}(?:[T\s]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?\b")
IP_PORT_RE = re.compile(r"(?<!\d)/?(?:\d{1,3}\.){3}\d{1,3}(?::\d{1,5})?\b")
RPC_CHANNEL_RE = re.compile(r"\[channel=org\.apache\.dubbo\.[^\]]+\]")
KV_DYNAMIC_RE = re.compile(
    r'(\b[A-Za-z_][A-Za-z0-9_]*(?:Id|ID|No|Mobile|Phone|Tel|Key|Token|Session|Order|TraceId)\s*[:=]\s*)(?:"[^"]*"|\'[^\']*\'|[A-Za-z0-9_.-]+)'
)
HEX_LONG_RE = re.compile(r"\b[0-9a-fA-F]{16,}\b")
LONG_NUM_RE = re.compile(r"(?<![A-Za-z0-9_])\d{5,}(?![A-Za-z0-9_])")
CGLIB_HASH_RE = re.compile(r"\$\$[A-Za-z0-9_]+\$\$[0-9a-fA-F]+")
LAMBDA_HASH_RE = re.compile(r"\$Lambda\$[0-9]+/(?:0x)?[0-9a-fA-F]+")
JAVA_OBJ_HASH_RE = re.compile(r"(?<=[A-Za-z0-9_$])@[0-9a-fA-F]{6,12}\b")
STACK_FRAME_RE = re.compile(r"\bat\s+([A-Za-z0-9_$<>.-]+)\([^)]*\)")
SUMMARY_HEAD_RE = re.compile(r"【一句话根因】\s*[:：]?\s*(.+?)(?=\n\s*【|$)", re.DOTALL)
CN_ID_CARD_RE = re.compile(r"(?<![0-9A-Za-z])\d{17}[\dXx](?![0-9A-Za-z])")
CN_MOBILE_RE = re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)")
EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")
QUERY_SECRET_RE = re.compile(
    r"((?:access_token|webhook_secret|secret|sign|token|password|passwd)\s*[:=]\s*)([^\s&\"'`,;]+)",
    re.IGNORECASE,
)
BEARER_SECRET_RE = re.compile(r"\bBearer\s+[A-Za-z0-9_.-]{12,}\b", re.IGNORECASE)
DING_SEC_RE = re.compile(r"\bSEC[0-9a-fA-F]{16,}\b")
MAX_DIGEST_ITEMS = 50
DIGEST_RETENTION_DAYS = 14
DEFAULT_SQL_YIELD_THRESHOLD = 12
DEFAULT_REALTIME_YIELD_MAX_WAIT_SEC = 180.0
DEFAULT_REALTIME_YIELD_POLL_SEC = 5.0

_ACTIVE_RUNS_LOCK = threading.Lock()
_ACTIVE_RUNS = 0
_LEDGER_FALLBACK_LOCK = threading.RLock()


def active_run_count() -> int:
    with _ACTIVE_RUNS_LOCK:
        return _ACTIVE_RUNS


@contextmanager
def _track_active_run() -> Iterator[None]:
    global _ACTIVE_RUNS
    with _ACTIVE_RUNS_LOCK:
        _ACTIVE_RUNS += 1
    try:
        yield
    finally:
        with _ACTIVE_RUNS_LOCK:
            _ACTIVE_RUNS = max(0, _ACTIVE_RUNS - 1)


def get_paths(bot_root: Path | str | None = None) -> dict[str, Path]:
    root = Path(bot_root or os.environ.get("QABOT_ROOT") or DEFAULT_BOT_ROOT).resolve()
    runtime = root / "runtime"
    return {
        "bot_root": root,
        "config": root / "config.json",
        "ledger": runtime / "alert-ledger.json",
        "lock": runtime / "alert-ledger.lock",
        "webhooks": runtime / "alert-webhooks.json",
        "logs_dir": runtime / "logs",
        "bridge_tasks": runtime / "bridge-tasks.json",
        "sql_state": runtime / "sql-state.json",
        "alerts_digest": root / "bot-workspace" / "kb" / "_auto" / "active-alerts.md",
    }


def _now_ms() -> int:
    return int(time.time() * 1000)


def _atomic_write_text(path: Path, content: str, mode: int | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
    tmp.write_text(content, encoding="utf-8")
    if mode is not None:
        os.chmod(tmp, mode)
    os.replace(tmp, path)
    if mode is not None:
        os.chmod(path, mode)


def _atomic_write_json(path: Path, data: Any, mode: int | None = None) -> None:
    _atomic_write_text(path, json.dumps(data, ensure_ascii=False, indent=2) + "\n", mode=mode)


def _safe_read_json(path: Path, default: Any) -> Any:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


@contextmanager
def ledger_lock(bot_root: Path | str | None = None) -> Iterator[None]:
    paths = get_paths(bot_root)
    lock_path = paths["lock"]
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    if fcntl is not None:
        with open(lock_path, "a+", encoding="utf-8") as fp:
            fcntl.flock(fp.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
    else:
        with _LEDGER_FALLBACK_LOCK:
            with open(lock_path, "a+", encoding="utf-8"):
                pass
            yield


def mask_webhook_url(url: str) -> str:
    raw = str(url or "").strip()
    if not raw:
        return ""
    try:
        parsed = urllib.parse.urlparse(raw)
        qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        token = (qs.get("access_token") or [""])[0]
        if token:
            tail = token[-4:] if len(token) > 4 else ""
            return f"{parsed.scheme}://{parsed.netloc}{parsed.path}?access_token=***{tail}"
        return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"
    except Exception:
        return "***"


def _empty_ledger() -> dict[str, Any]:
    return {
        "version": 1,
        "updated_at": None,
        "last_completed_date_by_watch": {},
        "last_attempt_by_watch": {},
        "items": {},
        "runs": [],
    }


def load_ledger(bot_root: Path | str | None = None) -> dict[str, Any]:
    paths = get_paths(bot_root)
    raw = _safe_read_json(paths["ledger"], None)
    base = _empty_ledger()
    if not isinstance(raw, dict):
        return base
    base.update({
        "version": int(raw.get("version") or 1),
        "updated_at": raw.get("updated_at"),
        "last_completed_date_by_watch": dict(raw.get("last_completed_date_by_watch") or {}),
        "last_attempt_by_watch": dict(raw.get("last_attempt_by_watch") or {}),
        "items": dict(raw.get("items") or {}),
        "runs": list(raw.get("runs") or []),
    })
    return base


def _sanitize_digest_text(text: str) -> str:
    cleaned = apply_deterministic_output_guardrails(str(text or ""))
    cleaned = QUERY_SECRET_RE.sub(r"\1[REDACTED_SECRET]", cleaned)
    cleaned = BEARER_SECRET_RE.sub("Bearer [REDACTED_SECRET]", cleaned)
    cleaned = DING_SEC_RE.sub("[REDACTED_SECRET]", cleaned)
    cleaned = EMAIL_RE.sub("<EMAIL>", cleaned)
    cleaned = CN_ID_CARD_RE.sub("<ID_CARD>", cleaned)
    cleaned = CN_MOBILE_RE.sub("<PHONE>", cleaned)
    return cleaned


def _sanitize_digest_inline(text: str) -> str:
    return re.sub(r"\s+", " ", _sanitize_digest_text(text)).strip()


def sync_sanitized_alerts_digest(
    ledger: dict[str, Any] | None = None,
    *,
    bot_root: Path | str | None = None,
) -> Path:
    """将告警台账投影为脱敏的活跃告警 Markdown 摘要（严禁读取或输出 alert-webhooks.json）。"""
    paths = get_paths(bot_root)
    out_path = paths["alerts_digest"]
    active_ledger = ledger if isinstance(ledger, dict) else load_ledger(bot_root)
    raw_items = active_ledger.get("items")
    items_map = raw_items if isinstance(raw_items, dict) else {}

    cutoff_date = (dt.date.today() - dt.timedelta(days=DIGEST_RETENTION_DAYS)).isoformat()
    active_statuses = {"open", "regressed", "investigating", "analyzed", "ignored"}

    selected: list[dict[str, Any]] = []
    for raw_id, raw_item in items_map.items():
        if not isinstance(raw_item, dict):
            continue
        item_status = str(raw_item.get("status") or "open").strip().lower()
        last_seen_date = str(raw_item.get("last_seen_date") or "").strip()
        if item_status in active_statuses or (last_seen_date and last_seen_date >= cutoff_date):
            item_copy = dict(raw_item)
            if not item_copy.get("id"):
                item_copy["id"] = str(raw_id)
            selected.append(item_copy)

    selected.sort(
        key=lambda it: (
            str(it.get("last_seen_date") or ""),
            str(it.get("last_seen_at") or ""),
            str(it.get("id") or ""),
        ),
        reverse=True,
    )
    selected = selected[:MAX_DIGEST_ITEMS]

    lines: list[str] = [
        "# 近期线上告警摘要（自动同步脱敏投影）",
        "",
        "> 本文件由 `alert_watcher` 自动从告警台账脱敏投影，供只读排障检索参考（不含任何 Webhook 凭据）。",
    ]

    if not selected:
        lines.extend(["", "当前暂无近期活跃告警记录。"])
    else:
        for it in selected:
            item_id = _sanitize_digest_inline(str(it.get("id") or "unknown"))
            app_name = _sanitize_digest_inline(str(it.get("app_name") or "unknown-app"))
            status = _sanitize_digest_inline(str(it.get("status") or "open"))
            last_seen_date = _sanitize_digest_inline(str(it.get("last_seen_date") or ""))
            total_hits = int(it.get("total_hits") or 0)
            error_tpl = _sanitize_digest_inline(str(it.get("error_template") or ""))
            latest_trace = _sanitize_digest_inline(str(it.get("latest_trace_id") or ""))
            raw_traces = it.get("sample_trace_ids") if isinstance(it.get("sample_trace_ids"), list) else []
            clean_traces = [_sanitize_digest_inline(str(t)) for t in raw_traces if str(t or "").strip()]
            inv = it.get("investigation") if isinstance(it.get("investigation"), dict) else {}
            inv_summary = _sanitize_digest_inline(str(inv.get("summary") or "")) or "暂无排查摘要"
            note = _sanitize_digest_inline(str(it.get("note") or "")) or "无"

            trace_parts: list[str] = []
            if latest_trace:
                trace_parts.append(f"latest=`{latest_trace}`")
            if clean_traces:
                trace_parts.append("samples=" + ", ".join(f"`{t}`" for t in clean_traces[:MAX_SAMPLE_TRACE_IDS]))
            trace_display = " | ".join(trace_parts) if trace_parts else "无"

            lines.extend(
                [
                    "",
                    f"## [{item_id}] {app_name} (`{status}`)",
                    f"- **告警 ID**: `{item_id}`",
                    f"- **应用名称**: `{app_name}`",
                    f"- **状态**: `{status}`",
                    f"- **最近出现日期**: `{last_seen_date or '未知'}`（累计命中 {total_hits} 次）",
                    f"- **报错模板**: `{error_tpl}`",
                    f"- **关联 traceId**: {trace_display}",
                    f"- **自动排查摘要**: {inv_summary}",
                    f"- **值班备注**: {note}",
                ]
            )

    final_md = _sanitize_digest_text("\n".join(lines)) + "\n"
    _atomic_write_text(out_path, final_md)
    return out_path


def save_ledger(ledger: dict[str, Any], bot_root: Path | str | None = None) -> dict[str, Any]:
    paths = get_paths(bot_root)
    ledger["updated_at"] = _now_ms()
    if len(ledger.get("runs") or []) > MAX_RUNS_HISTORY:
        ledger["runs"] = ledger["runs"][:MAX_RUNS_HISTORY]
    _atomic_write_json(paths["ledger"], ledger)
    try:
        sync_sanitized_alerts_digest(ledger, bot_root=bot_root)
    except Exception:
        pass
    return ledger


def load_webhooks(bot_root: Path | str | None = None) -> dict[str, dict[str, Any]]:
    paths = get_paths(bot_root)
    raw = _safe_read_json(paths["webhooks"], {})
    if not isinstance(raw, dict):
        return {}
    return {str(k): dict(v) for k, v in raw.items() if isinstance(v, dict)}


def save_webhooks(webhooks: dict[str, dict[str, Any]], bot_root: Path | str | None = None) -> None:
    paths = get_paths(bot_root)
    _atomic_write_json(paths["webhooks"], webhooks, mode=0o600)


def load_bot_config(bot_root: Path | str | None = None) -> dict[str, Any]:
    paths = get_paths(bot_root)
    cfg = _safe_read_json(paths["config"], {})
    return cfg if isinstance(cfg, dict) else {}


def _strip_html_and_unescape(text: str) -> str:
    if not text:
        return ""
    unescaped = html.unescape(str(text))
    return HTML_TAG_RE.sub("", unescaped).strip()


def normalize_error_template(error_message: str) -> tuple[str, bool]:
    """将动态参数（ID、IP、时间、UUID 等）归一化为稳定告警模板，并返回是否属于空泛报错。"""
    cleaned = _strip_html_and_unescape(error_message)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if not cleaned:
        return "<EMPTY_ERROR>", True

    tpl = RPC_CHANNEL_RE.sub("[channel=<RPC_CHANNEL>]", cleaned)
    tpl = CGLIB_HASH_RE.sub("$$<CGLIB>", tpl)
    tpl = LAMBDA_HASH_RE.sub("$Lambda", tpl)
    tpl = JAVA_OBJ_HASH_RE.sub("@<HASH>", tpl)
    tpl = UUID_RE.sub("<UUID>", tpl)
    tpl = DATETIME_RE.sub("<TIME>", tpl)
    tpl = IP_PORT_RE.sub("<IP>", tpl)
    tpl = KV_DYNAMIC_RE.sub(r"\1<VAL>", tpl)
    tpl = HEX_LONG_RE.sub("<HEX>", tpl)
    tpl = LONG_NUM_RE.sub("<NUM>", tpl)
    tpl = re.sub(r"\s+", " ", tpl).strip()

    core = re.sub(r"[^A-Za-z0-9\u4e00-\u9fff]+", " ", tpl).strip().lower()
    generic_cores = {"", "exception failure e", "exception failure", "error", "null", "unknown", "none", "exception", "system error"}
    is_generic = core in generic_cores or len(re.sub(r"\s+", "", core)) < 6
    return tpl, is_generic


def extract_fingerprint_signature(error_template: str, *, package_prefix: str = "") -> str:
    """提取用于指纹去重的稳定签名：含堆栈时仅保留异常头部与业务帧或首帧方法名。"""
    tpl = (error_template or "").strip()
    if not tpl:
        return ""
    m_first = STACK_FRAME_RE.search(tpl)
    if not m_first:
        return tpl
    head = tpl[: m_first.start()].strip()
    if len(head) > 240:
        head = head[:240].rstrip()
    frames = [m.group(1) for m in STACK_FRAME_RE.finditer(tpl)]
    clean_prefix = (package_prefix or "").strip()
    biz_frame = next((f for f in frames if clean_prefix and f.startswith(clean_prefix)), frames[0])
    return f"{head} | at {biz_frame}"


def compute_fingerprint(watch_id: str, app_name: str, error_template: str, *, package_prefix: str = "") -> str:
    sig = extract_fingerprint_signature(error_template, package_prefix=package_prefix)
    seed = f"{watch_id.strip()}|{app_name.strip().lower()}|{sig.strip()}"
    return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:16]


def is_realtime_qa_busy(
    bot_root: Path | str | None = None,
    *,
    sql_busy_threshold: int = DEFAULT_SQL_YIELD_THRESHOLD,
    now_sec: float | None = None,
) -> tuple[bool, str]:
    """检测当前是否有正在执行的实时问答或生产 SQL 配额紧张，供告警后台排查主动礼让。"""
    paths = get_paths(bot_root)
    cur_ts = time.time() if now_sec is None else float(now_sec)

    tasks_data = _safe_read_json(paths["bridge_tasks"], {})
    if isinstance(tasks_data, dict):
        pid = int(tasks_data.get("pid") or 0)
        pid_alive = False
        if pid > 0:
            try:
                os.kill(pid, 0)
                pid_alive = True
            except OSError:
                pid_alive = False
        active_list = tasks_data.get("active")
        if pid_alive and isinstance(active_list, list) and len(active_list) > 0:
            return True, f"active_realtime_tasks={len(active_list)}"

    sql_data = _safe_read_json(paths["sql_state"], {})
    if isinstance(sql_data, dict) and sql_busy_threshold > 0:
        recent = [
            float(t)
            for t in (sql_data.get("recent_timestamps") or [])
            if cur_ts - float(t) < 300.0
        ]
        if len(recent) >= sql_busy_threshold:
            return True, f"sql_prod_5m={len(recent)}/{sql_busy_threshold}"

    return False, ""


def wait_for_realtime_idle(
    bot_root: Path | str | None = None,
    *,
    sql_busy_threshold: int = DEFAULT_SQL_YIELD_THRESHOLD,
    max_wait_sec: float = DEFAULT_REALTIME_YIELD_MAX_WAIT_SEC,
    poll_sec: float = DEFAULT_REALTIME_YIELD_POLL_SEC,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> float:
    waited = 0.0
    step = max(0.05, float(poll_sec))
    limit = max(0.0, float(max_wait_sec))
    while waited < limit:
        busy, _reason = is_realtime_qa_busy(bot_root, sql_busy_threshold=sql_busy_threshold)
        if not busy:
            break
        nap = min(step, limit - waited)
        sleep_fn(nap)
        waited += nap
    return waited


def parse_alert_message(msg: dict[str, Any]) -> dict[str, Any] | None:
    """解析群里的结构化 Markdown 告警消息。"""
    raw_text = str(msg.get("text") or "").strip()
    if not raw_text:
        return None

    lines = raw_text.splitlines()
    rule_title = ""
    fields: dict[str, str] = {}
    current_key: str | None = None
    log_url = ""

    for idx, raw_line in enumerate(lines):
        line = raw_line.strip()
        if not log_url:
            m_log = LOG_LINK_RE.search(line)
            if m_log:
                log_url = m_log.group(1).strip()

        if idx == 0 and line.startswith("#"):
            rule_title = _strip_html_and_unescape(line.lstrip("#").strip())
            continue

        m_field = FIELD_HEADER_RE.match(line)
        if m_field:
            current_key = m_field.group(1).strip()
            fields[current_key] = _strip_html_and_unescape(m_field.group(2))
        elif current_key and line:
            if line.startswith("[查看日志]"):
                continue
            prev = fields.get(current_key, "")
            extra = _strip_html_and_unescape(line)
            if extra:
                fields[current_key] = f"{prev}\n{extra}".strip() if prev else extra

    app_name = fields.get("应用名称", "").strip() or fields.get("服务名称", "").strip()
    if not app_name and not fields.get("报错信息") and not rule_title:
        return None

    raw_trace = (fields.get("日志traceId") or fields.get("traceId") or "").strip()
    trace_id = raw_trace.split("||", 1)[0].strip() if raw_trace else ""
    error_message = (fields.get("报错信息") or fields.get("事件明细") or "").strip()

    try:
        alert_count = max(1, int(re.sub(r"\D", "", fields.get("当前告警次数", "1")) or "1"))
    except ValueError:
        alert_count = 1

    create_time = str(msg.get("createTime") or "").strip()
    first_trigger_time = fields.get("首次触发时间", "").strip() or create_time

    return {
        "message_id": str(msg.get("messageId") or "").strip(),
        "conversation_id": str(msg.get("conversationId") or "").strip(),
        "sender": str(msg.get("sender") or "").strip(),
        "create_time": create_time,
        "first_trigger_time": first_trigger_time,
        "rule_title": rule_title,
        "status": fields.get("状态", "").strip(),
        "env": fields.get("环境", "").strip(),
        "app_name": app_name,
        "level": fields.get("事件级别", "").strip(),
        "raw_trace_id": raw_trace,
        "trace_id": trace_id,
        "error_message": error_message,
        "detail": fields.get("事件明细", "").strip(),
        "alert_count": alert_count,
        "log_url": log_url,
    }


def _match_watch_rule(parsed: dict[str, Any], watch: dict[str, Any]) -> bool:
    expected_app = str(watch.get("app_name") or "").strip().lower()
    if expected_app and parsed.get("app_name", "").strip().lower() != expected_app:
        return False

    kw = str(watch.get("keyword_filter") or "").strip().lower()
    if kw:
        haystack = "\n".join([
            parsed.get("rule_title", ""),
            parsed.get("error_message", ""),
            parsed.get("detail", ""),
            parsed.get("app_name", ""),
        ]).lower()
        if kw not in haystack:
            return False

    sender_filter = str(watch.get("sender_filter") or "").strip().lower()
    if sender_filter and parsed.get("sender", "").strip().lower() != sender_filter:
        return False

    return True


def fetch_group_messages_for_date(
    group_id: str,
    target_date: str,
    *,
    profile: str = "",
    cfg: dict[str, Any] | None = None,
    bot_root: Path | str | None = None,
) -> dict[str, Any]:
    """通过当前配置的 IMAdapter 按自然日拉取群消息。"""
    root = Path(bot_root or DEFAULT_BOT_ROOT).resolve()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from bridge.im import create_im_adapter

    active_cfg = cfg if cfg is not None else load_bot_config(root)
    adapter = create_im_adapter(active_cfg)
    return adapter.fetch_channel_messages_for_date(group_id, target_date, profile=profile)


def _merge_unique_recent(existing: list[str], incoming: list[str], limit: int) -> list[str]:
    merged: list[str] = []
    seen: set[str] = set()
    for val in [*incoming, *existing]:
        clean = str(val or "").strip()
        if not clean or clean in seen:
            continue
        seen.add(clean)
        merged.append(clean)
        if len(merged) >= limit:
            break
    return merged


def upsert_alerts_for_date(
    ledger: dict[str, Any],
    watch: dict[str, Any],
    target_date: str,
    raw_messages: list[dict[str, Any]],
) -> dict[str, Any]:
    watch_id = str(watch.get("id") or "default").strip()
    watch_name = str(watch.get("name") or watch_id).strip()
    default_repo = str(watch.get("repo") or "").strip()
    package_prefix = str(watch.get("package_prefix") or "").strip()

    grouped: dict[str, dict[str, Any]] = {}
    matched_count = 0

    for msg in raw_messages:
        parsed = parse_alert_message(msg)
        if not parsed or not _match_watch_rule(parsed, watch):
            continue
        matched_count += 1
        app_name = parsed["app_name"] or str(watch.get("app_name") or "").strip()
        error_tpl, is_generic = normalize_error_template(parsed["error_message"])
        fp = compute_fingerprint(watch_id, app_name, error_tpl, package_prefix=package_prefix)

        bucket = grouped.get(fp)
        event_ts = parsed["create_time"] or parsed["first_trigger_time"] or f"{target_date} 00:00:00"
        if bucket is None:
            bucket = {
                "fingerprint": fp,
                "app_name": app_name,
                "env": parsed["env"],
                "level": parsed["level"],
                "error_template": error_tpl,
                "is_generic": is_generic,
                "day_hits": 0,
                "first_at": event_ts,
                "last_at": event_ts,
                "rule_titles": [],
                "sample_messages": [],
                "sample_trace_ids": [],
                "latest_trace_id": "",
                "latest_log_url": "",
                "latest_event_status": parsed["status"],
            }
            grouped[fp] = bucket

        bucket["day_hits"] += 1
        if event_ts < bucket["first_at"]:
            bucket["first_at"] = event_ts
        if event_ts >= bucket["last_at"]:
            bucket["last_at"] = event_ts
            if parsed["trace_id"]:
                bucket["latest_trace_id"] = parsed["trace_id"]
            if parsed["log_url"]:
                bucket["latest_log_url"] = parsed["log_url"]
            if parsed["status"]:
                bucket["latest_event_status"] = parsed["status"]
            if parsed["level"]:
                bucket["level"] = parsed["level"]
            if parsed["env"]:
                bucket["env"] = parsed["env"]

        if parsed["rule_title"] and parsed["rule_title"] not in bucket["rule_titles"]:
            bucket["rule_titles"].append(parsed["rule_title"])
        if parsed["error_message"]:
            bucket["sample_messages"] = _merge_unique_recent(bucket["sample_messages"], [parsed["error_message"]], MAX_SAMPLE_MESSAGES)
        if parsed["trace_id"]:
            bucket["sample_trace_ids"] = _merge_unique_recent(bucket["sample_trace_ids"], [parsed["trace_id"]], MAX_SAMPLE_TRACE_IDS)
            if not bucket["latest_trace_id"]:
                bucket["latest_trace_id"] = parsed["trace_id"]
        if parsed["log_url"] and not bucket["latest_log_url"]:
            bucket["latest_log_url"] = parsed["log_url"]

    items: dict[str, dict[str, Any]] = ledger.setdefault("items", {})
    new_ids: list[str] = []
    regressed_ids: list[str] = []
    updated_ids: list[str] = []
    need_investigate_ids: list[str] = []

    for fp, b in grouped.items():
        item_id = f"alrt_{fp}"
        existing = items.get(item_id)
        if existing is None:
            daily_counts = {target_date: b["day_hits"]}
            item = {
                "id": item_id,
                "fingerprint": fp,
                "watch_id": watch_id,
                "watch_name": watch_name,
                "app_name": b["app_name"],
                "repo": default_repo,
                "env": b["env"],
                "level": b["level"],
                "rule_titles": b["rule_titles"],
                "error_template": b["error_template"],
                "is_generic": b["is_generic"],
                "sample_error": (b["sample_messages"][0] if b["sample_messages"] else b["error_template"]),
                "sample_messages": b["sample_messages"],
                "sample_trace_ids": b["sample_trace_ids"],
                "latest_trace_id": b["latest_trace_id"],
                "latest_log_url": b["latest_log_url"],
                "latest_event_status": b["latest_event_status"],
                "first_seen_date": target_date,
                "last_seen_date": target_date,
                "first_seen_at": b["first_at"],
                "last_seen_at": b["last_at"],
                "daily_counts": daily_counts,
                "total_hits": b["day_hits"],
                "status": "open",
                "resolved_date": "",
                "last_regressed_date": "",
                "note": "",
                "investigation": {
                    "status": "pending",
                    "summary": "",
                    "detail": "",
                    "audit_id": "",
                    "trace_id_used": "",
                    "elapsed_ms": 0,
                    "investigated_at": "",
                    "error": "",
                },
            }
            items[item_id] = item
            new_ids.append(item_id)
            need_investigate_ids.append(item_id)
            continue

        daily_counts = dict(existing.get("daily_counts") or {})
        daily_counts[target_date] = b["day_hits"]
        existing["daily_counts"] = dict(sorted(daily_counts.items()))
        existing["total_hits"] = sum(int(v or 0) for v in existing["daily_counts"].values())

        if not existing.get("first_seen_date") or target_date < existing["first_seen_date"]:
            existing["first_seen_date"] = target_date
        if not existing.get("last_seen_date") or target_date >= existing["last_seen_date"]:
            existing["last_seen_date"] = target_date
        if not existing.get("first_seen_at") or b["first_at"] < existing["first_seen_at"]:
            existing["first_seen_at"] = b["first_at"]
        if not existing.get("last_seen_at") or b["last_at"] >= existing["last_seen_at"]:
            existing["last_seen_at"] = b["last_at"]
            if b["latest_trace_id"]:
                existing["latest_trace_id"] = b["latest_trace_id"]
            if b["latest_log_url"]:
                existing["latest_log_url"] = b["latest_log_url"]
            if b["latest_event_status"]:
                existing["latest_event_status"] = b["latest_event_status"]
            if b["level"]:
                existing["level"] = b["level"]
            if b["env"]:
                existing["env"] = b["env"]

        existing["watch_name"] = watch_name
        if default_repo and not existing.get("repo"):
            existing["repo"] = default_repo
        existing["rule_titles"] = _merge_unique_recent(existing.get("rule_titles") or [], b["rule_titles"], 10)
        existing["sample_messages"] = _merge_unique_recent(existing.get("sample_messages") or [], b["sample_messages"], MAX_SAMPLE_MESSAGES)
        if existing["sample_messages"]:
            existing["sample_error"] = existing["sample_messages"][0]
        existing["sample_trace_ids"] = _merge_unique_recent(existing.get("sample_trace_ids") or [], b["sample_trace_ids"], MAX_SAMPLE_TRACE_IDS)

        prev_status = str(existing.get("status") or "open")
        resolved_date = str(existing.get("resolved_date") or "")
        if prev_status == "resolved" and target_date > resolved_date:
            existing["status"] = "regressed"
            existing["last_regressed_date"] = target_date
            inv = existing.setdefault("investigation", {})
            inv["status"] = "pending"
            inv["error"] = ""
            regressed_ids.append(item_id)
            need_investigate_ids.append(item_id)
        else:
            updated_ids.append(item_id)

    return {
        "matched_messages": matched_count,
        "unique_templates": len(grouped),
        "new_ids": new_ids,
        "regressed_ids": regressed_ids,
        "updated_ids": updated_ids,
        "need_investigate_ids": need_investigate_ids,
    }


def build_alert_investigation_prompt(item: dict[str, Any], *, watch: dict[str, Any] | None = None) -> str:
    app_name = str(item.get("app_name") or "")
    repo = str(item.get("repo") or (watch or {}).get("repo") or "")
    rule_titles = "、".join(item.get("rule_titles") or []) or str(item.get("watch_name") or "")
    error_tpl = str(item.get("error_template") or "")
    samples = item.get("sample_messages") or []
    sample_block = "\n".join(f"- {s}" for s in samples[:3]) or f"- {error_tpl}"
    trace_ids = item.get("sample_trace_ids") or []
    latest_trace = str(item.get("latest_trace_id") or (trace_ids[0] if trace_ids else ""))
    other_traces = [t for t in trace_ids if t and t != latest_trace]
    is_generic = bool(item.get("is_generic"))
    last_date = str(item.get("last_seen_date") or "")
    day_hits = int((item.get("daily_counts") or {}).get(last_date, 0))

    custom_tpl = str((watch or {}).get("prompt_template") or "").strip()
    if custom_tpl:
        return custom_tpl.format(
            app_name=app_name,
            repo=repo,
            rule_titles=rule_titles,
            env=item.get("env") or "prod",
            level=item.get("level") or "unknown",
            error_template=error_tpl,
            last_date=last_date,
            day_hits=day_hits,
            total_hits=item.get("total_hits") or day_hits,
            latest_trace=latest_trace or "（缺失）",
            other_traces=", ".join(other_traces) if other_traces else "无",
            sample_block=sample_block,
        )

    generic_hint = (
        "\n- 注意：该报错正文属于空泛模板，请尽量结合多个不同 traceId 或上下文判断是否为同一代码位置。\n"
        if is_generic and len(trace_ids) >= 2
        else ""
    )
    repo_hint = f"`bot-workspace/repos/{repo}`" if repo else "`bot-workspace/repos/` 对应服务仓库"

    return (
        f"请以只读排障模式分析以下线上业务告警的真实原因，并给出精炼结论。\n\n"
        f"- 应用名称：{app_name}\n"
        f"- 关联仓库：{repo or '（未指定，可按应用定位）'}\n"
        f"- 触发规则：{rule_titles}\n"
        f"- 环境/级别：{item.get('env') or 'prod'} / {item.get('level') or 'unknown'}\n"
        f"- 报错模板：{error_tpl}\n"
        f"- 最近日期({last_date})命中次数：{day_hits} 次（累计 {item.get('total_hits') or day_hits} 次）\n"
        f"- 最新 traceId：{latest_trace or '（缺失）'}\n"
        f"- 其他样本 traceId：{', '.join(other_traces) if other_traces else '无'}\n"
        f"- 代表性报错原文：\n{sample_block}\n"
        f"{generic_hint}\n"
        f"排查步骤建议：\n"
        f"1. 在 {repo_hint} 中检索相关报错日志与抛出位置，确认触发条件（是真实代码 Bug、下游超时/异常、还是把正常业务校验打成了 ERROR 级别）；\n"
        f"2. 如 config.json 中接入了日志 CLI 或只读数据库（sqlq），可结合 traceId 与相关条件进一步核实；\n"
        f"3. 严禁输出密钥、Token 或连接凭据，严禁提出修改线上的越权操作。\n\n"
        f"请严格按以下 4 节固定格式输出：\n"
        f"【一句话根因】<不超过 60 字概括真正原因>\n"
        f"【异常定位】<类/方法/文件、触发路径与关键参数条件>\n"
        f"【影响评估】<归类：真实代码缺陷 / 外部依赖或偶发瞬断 / 已知业务校验误报ERROR，并说明是否需要研发修复>\n"
        f"【排查证据】<列出实际核查的 traceId、关键日志或源码文件名>"
    )


def _extract_one_line_summary(text: str) -> str:
    clean = str(text or "").strip()
    m = SUMMARY_HEAD_RE.search(clean)
    if m:
        line = re.sub(r"\s+", " ", m.group(1)).strip()
        return line[:160]
    for raw_line in clean.splitlines():
        s = raw_line.strip().lstrip("#*-").strip()
        if s:
            return s[:160]
    return ""


def _default_ask_fn(prompt: str, *, sender: str = "alert-watcher", task_id: str = "") -> tuple[str, Path, dict[str, Any]]:
    bridge_mod = sys.modules.get("bridge_mod") or sys.modules.get("bridge.bridge") or sys.modules.get("bridge")
    if bridge_mod is None or not hasattr(bridge_mod, "ask_bot_detailed"):
        bridge_file = Path(__file__).resolve().parent / "bridge.py"
        spec = importlib.util.spec_from_file_location("bridge_mod", str(bridge_file))
        assert spec is not None and spec.loader is not None
        bridge_mod = importlib.util.module_from_spec(spec)
        sys.modules["bridge_mod"] = bridge_mod
        spec.loader.exec_module(bridge_mod)
    return bridge_mod.ask_bot_detailed(prompt, sender=sender, task_id=task_id)


def reset_stale_investigating_items(bot_root: Path | str | None = None) -> list[str]:
    reset_ids: list[str] = []
    with ledger_lock(bot_root):
        ledger = load_ledger(bot_root)
        items = ledger.get("items")
        if not isinstance(items, dict):
            return reset_ids
        for item in items.values():
            if not isinstance(item, dict):
                continue
            inv = item.get("investigation")
            inv_status = str(inv.get("status") or "") if isinstance(inv, dict) else ""
            if item.get("status") != "investigating" and inv_status != "running":
                continue
            last_regressed = str(item.get("last_regressed_date") or "")
            resolved_date = str(item.get("resolved_date") or "")
            item["status"] = "regressed" if (last_regressed and last_regressed > resolved_date) else "open"
            inv_obj = item.setdefault("investigation", {})
            inv_obj["status"] = "pending"
            inv_obj["error"] = "上次排查因服务重启中断，已重置待排查"
            item_id = str(item.get("id") or "").strip()
            if item_id:
                reset_ids.append(item_id)
        if reset_ids:
            save_ledger(ledger, bot_root)
    return reset_ids


def investigate_alert_item(
    alert_id: str,
    *,
    bot_root: Path | str | None = None,
    watch: dict[str, Any] | None = None,
    ask_fn: Callable[..., tuple[str, Path, dict[str, Any]]] | None = None,
) -> dict[str, Any]:
    with _track_active_run():
        with ledger_lock(bot_root):
            ledger = load_ledger(bot_root)
            item = ledger.get("items", {}).get(alert_id)
            if not item:
                raise ValueError(f"未找到告警记录: {alert_id}")
            prev_status = str(item.get("status") or "open")
            item["status"] = "investigating"
            inv = item.setdefault("investigation", {})
            inv["status"] = "running"
            inv["error"] = ""
            save_ledger(ledger, bot_root)
            item_snapshot = json.loads(json.dumps(item, ensure_ascii=False))

        prompt = build_alert_investigation_prompt(item_snapshot, watch=watch)
        runner = ask_fn or _default_ask_fn
        task_id = f"alert_{item_snapshot.get('fingerprint', alert_id)}_{dt.date.today().isoformat()}"

        try:
            reply, _audit_path, audit_record = runner(prompt, sender="alert-watcher", task_id=task_id)
            raw_reply = str(reply or "")
            summary = _extract_one_line_summary(raw_reply)
            is_err = bool(audit_record.get("is_error"))
            with ledger_lock(bot_root):
                ledger = load_ledger(bot_root)
                target = ledger.get("items", {}).get(alert_id)
                if not target:
                    raise ValueError(f"告警记录已不存在: {alert_id}")
                target["status"] = "open" if is_err else "analyzed"
                if is_err and prev_status == "regressed":
                    target["status"] = "regressed"
                target["investigation"] = {
                    "status": "failed" if is_err else "done",
                    "summary": summary,
                    "detail": raw_reply,
                    "audit_id": str(audit_record.get("audit_id") or ""),
                    "trace_id_used": str(item_snapshot.get("latest_trace_id") or ""),
                    "elapsed_ms": int(audit_record.get("elapsed_ms") or 0),
                    "investigated_at": dt.datetime.now().isoformat(timespec="seconds"),
                    "error": raw_reply[:240] if is_err else "",
                }
                save_ledger(ledger, bot_root)
                return dict(target)
        except Exception as exc:
            err_msg = str(exc)[:300]
            with ledger_lock(bot_root):
                ledger = load_ledger(bot_root)
                target = ledger.get("items", {}).get(alert_id)
                if target:
                    target["status"] = "regressed" if prev_status == "regressed" else "open"
                    inv = target.setdefault("investigation", {})
                    inv["status"] = "failed"
                    inv["error"] = err_msg
                    inv["investigated_at"] = dt.datetime.now().isoformat(timespec="seconds")
                    save_ledger(ledger, bot_root)
            raise


def build_signed_webhook_url(webhook_url: str, secret: str = "", timestamp_ms: int | None = None) -> str:
    clean_url = str(webhook_url or "").strip()
    if not clean_url:
        raise ValueError("Webhook URL 不能为空")
    clean_secret = str(secret or "").strip()
    if not clean_secret:
        return clean_url
    ts = str(int(timestamp_ms if timestamp_ms is not None else time.time() * 1000))
    string_to_sign = f"{ts}\n{clean_secret}".encode("utf-8")
    hmac_code = hmac.new(clean_secret.encode("utf-8"), string_to_sign, digestmod=hashlib.sha256).digest()
    sign = urllib.parse.quote_plus(base64.b64encode(hmac_code).decode("utf-8"))
    sep = "&" if "?" in clean_url else "?"
    return f"{clean_url}{sep}timestamp={ts}&sign={sign}"


def send_markdown_webhook(
    webhook_url: str,
    secret: str,
    title: str,
    markdown_text: str,
    *,
    timeout_sec: int = 15,
) -> dict[str, Any]:
    signed_url = build_signed_webhook_url(webhook_url, secret)
    body = json.dumps(
        {
            "msgtype": "markdown",
            "markdown": {"title": title[:100], "text": str(markdown_text or "")},
        },
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        signed_url,
        data=body,
        headers={"Content-Type": "application/json; charset=utf-8"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        err_body = exc.read().decode("utf-8", errors="replace")[:200]
        raise RuntimeError(f"Webhook HTTP {exc.code}: {err_body}") from None
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Webhook 网络请求失败: {exc.reason}") from None

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return {"ok": True, "raw": raw[:200]}

    if isinstance(data, dict) and "errcode" in data and int(data.get("errcode", 0)) != 0:
        raise RuntimeError(f"Webhook 拒绝发送 (errcode={data.get('errcode')}): {data.get('errmsg')}")
    return data if isinstance(data, dict) else {"ok": True}


def format_daily_alert_markdown(
    watch: dict[str, Any],
    run_info: dict[str, Any],
    new_items: list[dict[str, Any]],
    regressed_items: list[dict[str, Any]],
    updated_items: list[dict[str, Any]],
) -> tuple[str, str]:
    watch_name = str(watch.get("name") or watch.get("id") or "告警巡检")
    app_name = str(watch.get("app_name") or "")
    target_date = str(run_info.get("target_date") or "")
    title = f"[告警巡检] {app_name or watch_name} ({target_date})"

    lines: list[str] = [
        f"### {title}",
        f"- **规则**：{watch_name}（`{app_name}`）",
        (
            f"- **统计**：命中 **{run_info.get('matched_messages', 0)}** 条 → 去重 **{run_info.get('unique_templates', 0)}** 类 "
            f"| 新增 **{len(new_items)}** | 复发 **{len(regressed_items)}** | 持续复现 **{len(updated_items)}**"
        ),
    ]

    def append_detail_section(header: str, items_list: list[dict[str, Any]]) -> None:
        if not items_list:
            return
        lines.append("")
        lines.append(f"#### {header}")
        for idx, it in enumerate(items_list, start=1):
            day_hits = int((it.get("daily_counts") or {}).get(target_date, 0))
            inv = it.get("investigation") or {}
            summary = inv.get("summary") or (
                "待排查（超出本次自动排查上限）" if inv.get("status") == "pending" else inv.get("error") or "未完成排查"
            )
            trace_id = str(it.get("latest_trace_id") or "")
            log_url = str(it.get("latest_log_url") or "")
            log_part = f" | [查看日志]({log_url})" if log_url else ""
            trace_part = f"`{trace_id}`" if trace_id else "无"
            lines.append(
                f"{idx}. **{it.get('error_template', '')[:120]}**（昨日 {day_hits} 次 / 累计 {it.get('total_hits', day_hits)} 次）\n"
                f"   - 根因：{summary}\n"
                f"   - traceId：{trace_part}{log_part}"
            )

    append_detail_section("🆕 新增告警及排查结论", new_items)
    append_detail_section("🔁 已修复后复发告警", regressed_items)

    if updated_items:
        lines.append("")
        lines.append("#### 📌 历史已有告警")
        for it in updated_items[:12]:
            day_hits = int((it.get("daily_counts") or {}).get(target_date, 0))
            status_tag = "已知噪音" if it.get("status") == "ignored" else "已归档"
            lines.append(
                f"- `{it.get('error_template', '')[:90]}` · {status_tag} · 昨日 {day_hits} 次 · 最近 `{it.get('last_seen_at', '')}`"
            )

    text = "\n".join(lines)
    if len(text) > MAX_MARKDOWN_CHARS:
        text = text[: MAX_MARKDOWN_CHARS - 32] + "\n\n> [内容过长已截断，请查看 runtime/alert-ledger.json]"
    return title, text


def run_watch_for_date(
    watch: dict[str, Any],
    target_date: str,
    *,
    bot_root: Path | str | None = None,
    trigger: str = "manual",
    investigate: bool = True,
    notify: bool = True,
    fetch_fn: Callable[..., dict[str, Any]] | None = None,
    ask_fn: Callable[..., tuple[str, Path, dict[str, Any]]] | None = None,
    send_webhook_fn: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    watch_id = str(watch.get("id") or "default").strip()
    watch_name = str(watch.get("name") or watch_id).strip()
    group_id = str(watch.get("group_id") or "").strip()
    if not group_id:
        raise ValueError(f"告警规则 {watch_id} 缺少 group_id")

    with _track_active_run():
        cfg = load_bot_config(bot_root)
        im_cfg = cfg.get("im") if isinstance(cfg.get("im"), dict) else {}
        profile = str(watch.get("profile") or im_cfg.get("default_profile") or cfg.get("dws_profile") or "").strip()
        started_at = _now_ms()
        run_id = f"run_{target_date.replace('-', '')}_{watch_id}_{started_at}"

        fetcher = fetch_fn or fetch_group_messages_for_date
        try:
            if fetch_fn is not None:
                fetched = fetcher(group_id, target_date, profile=profile)
            else:
                fetched = fetcher(group_id, target_date, profile=profile, cfg=cfg, bot_root=bot_root)
            raw_messages = list(fetched.get("messages") or [])
        except Exception as exc:
            err_msg = str(exc)[:300]
            with ledger_lock(bot_root):
                ledger = load_ledger(bot_root)
                ledger.setdefault("last_attempt_by_watch", {})[watch_id] = {
                    "date": target_date,
                    "ok": False,
                    "at": started_at,
                    "error": err_msg,
                }
                fail_run = {
                    "id": run_id,
                    "watch_id": watch_id,
                    "watch_name": watch_name,
                    "target_date": target_date,
                    "trigger": trigger,
                    "status": "failed",
                    "started_at": started_at,
                    "finished_at": _now_ms(),
                    "total_group_messages": 0,
                    "matched_messages": 0,
                    "unique_templates": 0,
                    "new_count": 0,
                    "regressed_count": 0,
                    "updated_count": 0,
                    "investigated_count": 0,
                    "notify_status": "skipped",
                    "error": err_msg,
                }
                ledger.setdefault("runs", []).insert(0, fail_run)
                save_ledger(ledger, bot_root)
            raise

        with ledger_lock(bot_root):
            ledger = load_ledger(bot_root)
            merge_res = upsert_alerts_for_date(ledger, watch, target_date, raw_messages)
            save_ledger(ledger, bot_root)

        need_inv = list(merge_res["need_investigate_ids"])
        max_inv = max(0, int(watch.get("max_investigate_per_run") or 10))
        investigated_count = 0
        investigate_errors: list[str] = []

        if investigate and watch.get("auto_investigate", True) and need_inv and max_inv > 0:
            for alert_id in need_inv[:max_inv]:
                if ask_fn is None:
                    wait_for_realtime_idle(bot_root)
                try:
                    investigate_alert_item(alert_id, bot_root=bot_root, watch=watch, ask_fn=ask_fn)
                    investigated_count += 1
                except Exception as exc:
                    investigate_errors.append(f"{alert_id}: {str(exc)[:100]}")

        with ledger_lock(bot_root):
            ledger = load_ledger(bot_root)
            items_map = ledger.get("items", {})
            new_items = [items_map[i] for i in merge_res["new_ids"] if i in items_map]
            regressed_items = [items_map[i] for i in merge_res["regressed_ids"] if i in items_map]
            updated_items = [items_map[i] for i in merge_res["updated_ids"] if i in items_map]

            run_record: dict[str, Any] = {
                "id": run_id,
                "watch_id": watch_id,
                "watch_name": watch_name,
                "target_date": target_date,
                "trigger": trigger,
                "status": "success",
                "started_at": started_at,
                "finished_at": _now_ms(),
                "total_group_messages": len(raw_messages),
                "matched_messages": merge_res["matched_messages"],
                "unique_templates": merge_res["unique_templates"],
                "new_count": len(new_items),
                "regressed_count": len(regressed_items),
                "updated_count": len(updated_items),
                "investigated_count": investigated_count,
                "notify_status": "skipped",
                "notify_error": "",
                "error": "; ".join(investigate_errors)[:240] if investigate_errors else "",
            }

            webhook_key = str(watch.get("notify_webhook_key") or "").strip()
            should_notify = (
                notify
                and bool(webhook_key)
                and (merge_res["matched_messages"] > 0 or bool(watch.get("notify_when_empty", False)))
            )

            if should_notify:
                webhooks = load_webhooks(bot_root)
                wh = webhooks.get(webhook_key)
                if not wh or not str(wh.get("webhook_url") or "").strip():
                    run_record["notify_status"] = "failed"
                    run_record["notify_error"] = f"未配置 Webhook: {webhook_key}"
                else:
                    try:
                        title, md_text = format_daily_alert_markdown(
                            watch, run_record, new_items, regressed_items, updated_items
                        )
                        sender_fn = send_webhook_fn or send_markdown_webhook
                        sender_fn(
                            str(wh.get("webhook_url") or ""),
                            str(wh.get("secret") or ""),
                            title,
                            md_text,
                        )
                        run_record["notify_status"] = "sent"
                    except Exception as exc:
                        run_record["notify_status"] = "failed"
                        run_record["notify_error"] = str(exc)[:200]

            ledger.setdefault("last_completed_date_by_watch", {})[watch_id] = target_date
            ledger.setdefault("last_attempt_by_watch", {})[watch_id] = {
                "date": target_date,
                "ok": True,
                "at": _now_ms(),
                "error": "",
            }
            ledger.setdefault("runs", []).insert(0, run_record)
            save_ledger(ledger, bot_root)

        return run_record


def should_run_watch(
    watch: dict[str, Any],
    ledger: dict[str, Any],
    now_dt: dt.datetime | None = None,
    *,
    retry_cooldown_sec: int = DEFAULT_RETRY_COOLDOWN_SEC,
) -> tuple[bool, str, str]:
    if not watch.get("enabled", True):
        return False, "", ""

    now = now_dt or dt.datetime.now()
    schedule_str = str(watch.get("schedule_time") or "12:30").strip()
    m = re.match(r"^(\d{1,2}):(\d{2})$", schedule_str)
    if not m:
        hour, minute = 12, 30
    else:
        hour = min(23, max(0, int(m.group(1))))
        minute = min(59, max(0, int(m.group(2))))

    lookback = max(0, int(watch.get("lookback_days") if watch.get("lookback_days") is not None else 1))
    target_date = (now.date() - dt.timedelta(days=lookback)).isoformat()
    scheduled_dt = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if now < scheduled_dt:
        return False, target_date, ""

    watch_id = str(watch.get("id") or "default").strip()
    completed = str((ledger.get("last_completed_date_by_watch") or {}).get(watch_id) or "")
    if completed >= target_date:
        return False, target_date, ""

    last_attempt = (ledger.get("last_attempt_by_watch") or {}).get(watch_id) or {}
    if last_attempt.get("date") == target_date and last_attempt.get("ok") is False:
        last_at_sec = float(last_attempt.get("at") or 0) / 1000.0
        if last_at_sec > 0 and (now.timestamp() - last_at_sec) < retry_cooldown_sec:
            return False, target_date, ""

    diff_sec = (now - scheduled_dt).total_seconds()
    trigger_kind = "schedule" if diff_sec <= 600 else "catchup"
    return True, target_date, trigger_kind


def run_due_watches(
    *,
    bot_root: Path | str | None = None,
    now_dt: dt.datetime | None = None,
    log_fn: Callable[[str], None] | None = None,
) -> list[dict[str, Any]]:
    cfg = load_bot_config(bot_root)
    watches = cfg.get("alert_watches") or []
    if not isinstance(watches, list) or not watches:
        return []

    ledger = load_ledger(bot_root)
    results: list[dict[str, Any]] = []
    for watch in watches:
        if not isinstance(watch, dict):
            continue
        due, target_date, trigger_kind = should_run_watch(watch, ledger, now_dt=now_dt)
        if not due:
            continue
        watch_id = str(watch.get("id") or "default")
        if log_fn:
            log_fn(f"ALERT_WATCH_START watch={watch_id} date={target_date} trigger={trigger_kind}")
        try:
            res = run_watch_for_date(watch, target_date, bot_root=bot_root, trigger=trigger_kind)
            results.append(res)
            if log_fn:
                log_fn(
                    f"ALERT_WATCH_DONE watch={watch_id} date={target_date} matched={res.get('matched_messages')} "
                    f"new={res.get('new_count')} regressed={res.get('regressed_count')} notify={res.get('notify_status')}"
                )
        except Exception as exc:
            if log_fn:
                log_fn(f"ALERT_WATCH_ERROR watch={watch_id} date={target_date} err={str(exc)[:200]}")
        ledger = load_ledger(bot_root)
    return results


def start_scheduler_thread(
    stop_event: threading.Event,
    log_fn: Callable[[str], None] | None = None,
    *,
    bot_root: Path | str | None = None,
    interval_sec: int = DEFAULT_SCHEDULE_INTERVAL_SEC,
) -> threading.Thread:
    def _loop() -> None:
        if log_fn:
            log_fn("ALERT_SCHEDULER_STARTED")
        try:
            reset_ids = reset_stale_investigating_items(bot_root=bot_root)
            if reset_ids and log_fn:
                log_fn(f"ALERT_WATCH_RESET_STALE ids={','.join(reset_ids)}")
        except Exception as exc:
            if log_fn:
                log_fn(f"ALERT_WATCH_RESET_STALE_ERR {str(exc)[:200]}")
        while not stop_event.is_set():
            try:
                run_due_watches(bot_root=bot_root, log_fn=log_fn)
            except Exception as exc:
                if log_fn:
                    log_fn(f"ALERT_SCHEDULER_EXCEPTION {str(exc)[:200]}")
            stop_event.wait(max(5, interval_sec))
        if log_fn:
            log_fn("ALERT_SCHEDULER_STOPPED")

    t = threading.Thread(target=_loop, name="alert-scheduler", daemon=True)
    t.start()
    return t


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="告警群定时巡检与去重排查工具")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_run = sub.add_parser("run", help="执行一次指定日期的告警巡检")
    p_run.add_argument("--watch-id", default="", help="指定规则 ID（省略则跑全部启用规则）")
    p_run.add_argument("--date", default="", help="目标日期 YYYY-MM-DD")
    p_run.add_argument("--no-investigate", action="store_true", help="跳过自动排查")
    p_run.add_argument("--no-notify", action="store_true", help="跳过发送 Webhook 通知")
    p_run.add_argument("--trigger", default="manual", help="触发方式标记")

    p_inv = sub.add_parser("investigate", help="对单条告警执行只读排查")
    p_inv.add_argument("alert_id", help="告警 ID（如 alrt_xxx）")

    sub.add_parser("sync-digest", help="从告警台账生成脱敏活跃告警摘要 Markdown")

    args = parser.parse_args(argv)
    bot_root = get_paths()["bot_root"]

    if args.cmd == "run":
        cfg = load_bot_config(bot_root)
        watches = [w for w in (cfg.get("alert_watches") or []) if isinstance(w, dict)]
        if args.watch_id:
            watches = [w for w in watches if str(w.get("id") or "") == args.watch_id]
            if not watches:
                print(json.dumps({"error": f"未找到告警规则: {args.watch_id}"}, ensure_ascii=False))
                return 2
        else:
            watches = [w for w in watches if w.get("enabled", True)]

        runs = []
        for w in watches:
            lookback = max(0, int(w.get("lookback_days") if w.get("lookback_days") is not None else 1))
            t_date = args.date.strip() or (dt.date.today() - dt.timedelta(days=lookback)).isoformat()
            res = run_watch_for_date(
                w,
                t_date,
                bot_root=bot_root,
                trigger=args.trigger,
                investigate=not args.no_investigate,
                notify=not args.no_notify,
            )
            runs.append(res)
        print(json.dumps({"ok": True, "runs": runs}, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "investigate":
        item = investigate_alert_item(args.alert_id, bot_root=bot_root)
        print(json.dumps({"ok": True, "item": item}, ensure_ascii=False, indent=2))
        return 0

    if args.cmd == "sync-digest":
        digest_path = sync_sanitized_alerts_digest(bot_root=bot_root)
        print(json.dumps({"ok": True, "path": str(digest_path)}, ensure_ascii=False))
        return 0

    return 2


if __name__ == "__main__":
    sys.exit(main())
