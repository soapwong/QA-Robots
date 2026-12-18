"""review_queue.py: 待人工审阅草稿队列与运行中草稿拦截请求持久化（线程锁 + 原子临时文件替换，跨平台免 fcntl）。"""

from __future__ import annotations

import json
import os
import re
import threading
import time
import uuid
from pathlib import Path
from typing import Any

MAX_REVIEW_ITEMS = 100
VALID_REVIEW_STATUSES = ("pending_review", "sent", "dismissed")
_TASK_ID_RE = re.compile(r"^[A-Za-z0-9._-]+$")
_QUEUE_LOCK = threading.Lock()


def _now_ms() -> int:
    return int(time.time() * 1000)


def _atomic_write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp-{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex[:6]}")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    for attempt in range(6):
        try:
            os.replace(tmp, path)
            return
        except PermissionError:
            if attempt >= 5:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass
                raise
            time.sleep(0.015 * (attempt + 1))


def _review_queue_path(bot_root: Path | str) -> Path:
    return Path(bot_root).resolve() / "runtime" / "review-queue.json"


def _intercept_dir(bot_root: Path | str) -> Path:
    return Path(bot_root).resolve() / "runtime" / "intercept-requests"


def _validate_task_id(task_id: str) -> str:
    clean = str(task_id or "").strip()
    if not clean or not _TASK_ID_RE.match(clean) or clean in (".", ".."):
        raise ValueError(f"非法 task_id: {task_id!r}")
    return clean


def _normalize_risk_reasons(raw: Any) -> list[str]:
    if not isinstance(raw, (list, tuple)):
        return []
    seen: set[str] = set()
    out: list[str] = []
    for item in raw:
        val = str(item or "").strip()
        if val and val not in seen:
            seen.add(val)
            out.append(val)
    return out


def _normalize_steps(raw: Any) -> list[dict[str, Any]]:
    if not isinstance(raw, list):
        return []
    out: list[dict[str, Any]] = []
    for item in raw:
        if isinstance(item, dict):
            out.append(dict(item))
    return out


def _normalize_review_item(item_dict: dict[str, Any], *, now_ms: int | None = None) -> dict[str, Any]:
    ts = _now_ms() if now_ms is None else int(now_ms)
    raw_id = str(item_dict.get("id") or "").strip()
    if not raw_id:
        raw_id = f"rev-{ts}-{uuid.uuid4().hex[:6]}"
    elif not raw_id.startswith("rev-"):
        raw_id = f"rev-{raw_id}"

    raw_status = str(item_dict.get("status") or "pending_review").strip().lower()
    status = raw_status if raw_status in VALID_REVIEW_STATUSES else "pending_review"

    created_at = int(item_dict.get("created_at") or ts)
    updated_at = int(item_dict.get("updated_at") or ts)

    normalized: dict[str, Any] = {
        "id": raw_id,
        "task_id": str(item_dict.get("task_id") or "").strip(),
        "audit_id": str(item_dict.get("audit_id") or "").strip(),
        "session_id": str(item_dict.get("session_id") or "").strip(),
        "prompt_fingerprint": str(item_dict.get("prompt_fingerprint") or "").strip(),
        "status": status,
        "risk_reasons": _normalize_risk_reasons(item_dict.get("risk_reasons")),
        "conversation_id": str(item_dict.get("conversation_id") or "").strip(),
        "chat_title": str(item_dict.get("chat_title") or "").strip(),
        "is_direct": bool(item_dict.get("is_direct", False)),
        "profile": str(item_dict.get("profile") or "").strip(),
        "ref_msg_id": str(item_dict.get("ref_msg_id") or "").strip(),
        "ref_sender_id": str(item_dict.get("ref_sender_id") or "").strip(),
        "sender_name": str(item_dict.get("sender_name") or "").strip(),
        "question": str(item_dict.get("question") or ""),
        "draft_reply": str(item_dict.get("draft_reply") or ""),
        "final_reply": str(item_dict.get("final_reply") or ""),
        "steps": _normalize_steps(item_dict.get("steps")),
        "created_at": created_at,
        "updated_at": updated_at,
    }
    sent_mid = str(item_dict.get("sent_message_id") or "").strip()
    if sent_mid:
        normalized["sent_message_id"] = sent_mid
    return normalized


def _read_queue_unlocked(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {"updated_at": 0, "items": []}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {"updated_at": 0, "items": []}
    if not isinstance(raw, dict):
        return {"updated_at": 0, "items": []}
    raw_items = raw.get("items")
    items: list[dict[str, Any]] = []
    if isinstance(raw_items, list):
        for it in raw_items:
            if isinstance(it, dict):
                items.append(_normalize_review_item(it))
    return {
        "updated_at": int(raw.get("updated_at") or 0),
        "items": items[:MAX_REVIEW_ITEMS],
    }


def _trim_review_items(items: list[dict[str, Any]], max_items: int = MAX_REVIEW_ITEMS) -> list[dict[str, Any]]:
    if len(items) <= max_items:
        return items
    pending = [it for it in items if it.get("status") == "pending_review"]
    if len(pending) >= max_items:
        return pending[:max_items]
    terminal = [it for it in items if it.get("status") != "pending_review"]
    keep_terminal_ids = {id(it) for it in terminal[: max_items - len(pending)]}
    trimmed = [it for it in items if it.get("status") == "pending_review" or id(it) in keep_terminal_ids]
    return trimmed[:max_items]


def load_review_queue(bot_root: Path | str) -> dict[str, Any]:
    """读取 `<bot_root>/runtime/review-queue.json`。"""
    path = _review_queue_path(bot_root)
    with _QUEUE_LOCK:
        return _read_queue_unlocked(path)


def enqueue_review_item(bot_root: Path | str, item_dict: dict[str, Any]) -> dict[str, Any]:
    """向待审草稿队列写入一条记录（最多保留 100 条），返回标准化后的条目。"""
    if not isinstance(item_dict, dict):
        raise TypeError("item_dict 必须为 dict")
    path = _review_queue_path(bot_root)
    now_ms = _now_ms()
    item = _normalize_review_item(item_dict, now_ms=now_ms)
    with _QUEUE_LOCK:
        state = _read_queue_unlocked(path)
        existing = [it for it in state["items"] if it.get("id") != item["id"]]
        merged = _trim_review_items([item, *existing], MAX_REVIEW_ITEMS)
        payload = {"updated_at": now_ms, "items": merged}
        _atomic_write_json(path, payload)
    return dict(item)


def update_review_item_status(
    bot_root: Path | str,
    review_id: str,
    *,
    status: str,
    final_reply: str = "",
    sent_message_id: str = "",
) -> dict[str, Any] | None:
    """更新指定 `review_id` 的状态（如 `sent` 或 `dismissed`），未命中返回 None。"""
    clean_id = str(review_id or "").strip()
    if not clean_id:
        return None
    clean_status = str(status or "").strip().lower()
    if clean_status not in VALID_REVIEW_STATUSES:
        raise ValueError(f"非法审阅状态: {status!r}，仅支持 {', '.join(VALID_REVIEW_STATUSES)}")
    path = _review_queue_path(bot_root)
    now_ms = _now_ms()
    updated_item: dict[str, Any] | None = None
    with _QUEUE_LOCK:
        state = _read_queue_unlocked(path)
        items = state["items"]
        for idx, it in enumerate(items):
            if it.get("id") == clean_id:
                next_it = dict(it)
                next_it["status"] = clean_status
                next_it["updated_at"] = now_ms
                if final_reply:
                    next_it["final_reply"] = str(final_reply)
                if sent_message_id:
                    next_it["sent_message_id"] = str(sent_message_id).strip()
                items[idx] = next_it
                updated_item = dict(next_it)
                break
        if updated_item is not None:
            _atomic_write_json(path, {"updated_at": now_ms, "items": items})
    return updated_item


def request_task_draft_intercept(
    bot_root: Path | str,
    task_id: str,
    reason: str = "manual_intercept",
) -> Path:
    """为运行中任务写入草稿拦截信标 `<bot_root>/runtime/intercept-requests/<task_id>.json`。"""
    clean_tid = _validate_task_id(task_id)
    clean_reason = str(reason or "manual_intercept").strip() or "manual_intercept"
    req_path = _intercept_dir(bot_root) / f"{clean_tid}.json"
    now_ms = _now_ms()
    with _QUEUE_LOCK:
        _atomic_write_json(
            req_path,
            {
                "task_id": clean_tid,
                "reason": clean_reason,
                "requested_at": now_ms,
            },
        )
    return req_path


def consume_task_draft_intercept(bot_root: Path | str, task_id: str) -> dict[str, Any] | None:
    """原子消费并删除指定任务的草稿拦截请求；若无拦截请求则返回 None。"""
    try:
        clean_tid = _validate_task_id(task_id)
    except ValueError:
        return None
    req_path = _intercept_dir(bot_root) / f"{clean_tid}.json"
    with _QUEUE_LOCK:
        if not req_path.is_file():
            return None
        payload: dict[str, Any]
        try:
            raw = json.loads(req_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                payload = {
                    "task_id": str(raw.get("task_id") or clean_tid).strip() or clean_tid,
                    "reason": str(raw.get("reason") or "manual_intercept").strip() or "manual_intercept",
                    "requested_at": int(raw.get("requested_at") or _now_ms()),
                }
            else:
                payload = {"task_id": clean_tid, "reason": "manual_intercept", "requested_at": _now_ms()}
        except Exception:
            payload = {"task_id": clean_tid, "reason": "manual_intercept", "requested_at": _now_ms()}
        try:
            req_path.unlink(missing_ok=True)
        except OSError:
            pass
        return payload
