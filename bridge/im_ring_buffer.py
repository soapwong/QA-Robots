#!/usr/bin/env python3
"""im_ring_buffer.py: 内存近期消息环形缓冲区、自适应防抖窗口计算与确定性输出护栏。"""

from __future__ import annotations

import re
import threading
import time
from collections import deque
from typing import Any, Iterable

DEFAULT_COMPLETE_QUESTION_CUE_RE = re.compile(
    r"(?:[?？]|(?<!\d)\d{6,19}(?!\d)|报错|异常|失败|为什么|怎么|如何|查一下|查下|帮我查|搜不到|无权限)"
)
SECRET_LEAK_RE = re.compile(
    r"(?:\bsk-[A-Za-z0-9_-]{16,}\b|(?:ANTHROPIC_AUTH_TOKEN|API_KEY|AUTH_TOKEN|ACCESS_TOKEN)\s*=\s*[A-Za-z0-9_.-]{8,})"
)


class RecentMessageRingBuffer:
    """按会话在内存中缓存近期聊天消息，减少频繁拉起外部 IM 查询子进程。"""

    def __init__(self, *, max_per_conv: int = 25, direct_ttl_sec: float = 12.0) -> None:
        self._max_per_conv = max(5, int(max_per_conv))
        self._direct_ttl_sec = max(0.0, float(direct_ttl_sec))
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[dict[str, Any]]] = {}
        self._seeded_at: dict[str, float] = {}

    def record_incoming_event(self, event: dict[str, Any] | Any, *, bot_name: str = "QABot") -> None:
        if isinstance(event, dict):
            conv_id = str(event.get("conversation_id") or "").strip()
            msg_id = str(event.get("message_id") or "").strip()
            content = str(event.get("content") or "").strip()
            sender = str(
                event.get("sender")
                or event.get("sender_name")
                or event.get("sender_id")
                or event.get("sender_user_id")
                or "用户"
            ).strip()
        else:
            conv_id = str(getattr(event, "conversation_id", "") or "").strip()
            msg_id = str(getattr(event, "message_id", "") or "").strip()
            content = str(getattr(event, "content", "") or "").strip()
            sender = str(
                getattr(event, "sender_name", "")
                or getattr(event, "sender_id", "")
                or getattr(event, "sender_user_id", "")
                or "用户"
            ).strip()

        if not conv_id or not content:
            return
        now_ts = time.time()
        ts_str = time.strftime("%H:%M:%S", time.localtime(now_ts))
        item = {
            "message_id": msg_id,
            "sender": sender,
            "time": ts_str,
            "timestamp": now_ts,
            "text": re.sub(r"\s+", " ", content)[:500],
            "role": "user",
        }
        with self._lock:
            dq = self._buckets.get(conv_id)
            if dq is None:
                dq = deque(maxlen=self._max_per_conv)
                self._buckets[conv_id] = dq
            if msg_id and any(m.get("message_id") == msg_id for m in dq):
                return
            dq.append(item)

    def record_outgoing_reply(
        self,
        conversation_id: str,
        *,
        message_id: str,
        content: str,
        bot_name: str = "QABot",
        kind: str = "reply",
    ) -> None:
        conv_id = (conversation_id or "").strip()
        clean = (content or "").strip()
        if not conv_id or not clean or kind == "ack":
            return
        now_ts = time.time()
        ts_str = time.strftime("%H:%M:%S", time.localtime(now_ts))
        role = "assistant" if kind in ("reply", "clarify", "quick") else "tool"
        item = {
            "message_id": (message_id or "").strip(),
            "sender": f"{bot_name}(助手)" if role == "assistant" else f"{bot_name}(工具代发)",
            "time": ts_str,
            "timestamp": now_ts,
            "text": re.sub(r"\s+", " ", clean)[:500],
            "role": role,
        }
        with self._lock:
            dq = self._buckets.get(conv_id)
            if dq is None:
                dq = deque(maxlen=self._max_per_conv)
                self._buckets[conv_id] = dq
            if item["message_id"] and any(m.get("message_id") == item["message_id"] for m in dq):
                return
            dq.append(item)

    def seed_from_fetched(self, conversation_id: str, messages: list[dict[str, Any]]) -> None:
        conv_id = (conversation_id or "").strip()
        if not conv_id:
            return
        with self._lock:
            dq = deque(maxlen=self._max_per_conv)
            for m in messages[-self._max_per_conv :]:
                if isinstance(m, dict):
                    dq.append(dict(m))
            self._buckets[conv_id] = dq
            self._seeded_at[conv_id] = time.monotonic()

    def get_cached_recent(
        self,
        conversation_id: str,
        *,
        is_direct: bool,
        exclude_msg_ids: set[str],
        ack_text: str = "",
        limit: int = 10,
    ) -> list[dict[str, Any]] | None:
        conv_id = (conversation_id or "").strip()
        if not conv_id or limit <= 0:
            return None
        with self._lock:
            seeded_ts = self._seeded_at.get(conv_id)
            if seeded_ts is None:
                return None
            if is_direct and (time.monotonic() - seeded_ts) > self._direct_ttl_sec:
                return None
            dq = self._buckets.get(conv_id)
            if not dq:
                return []
            items = list(dq)

        clean_ack = (ack_text or "").strip()
        filtered: list[dict[str, Any]] = []
        for m in items:
            mid = str(m.get("message_id") or "").strip()
            if mid and mid in exclude_msg_ids:
                continue
            txt = str(m.get("text") or "").strip()
            if not txt or (clean_ack and txt == clean_ack):
                continue
            filtered.append(dict(m))
        return filtered[-limit:]


def compute_adaptive_debounce_sec(
    configured_sec: float,
    *,
    question: str,
    explicit_trigger: bool = False,
    quoted_bot_hit: bool = False,
    is_fast_track: bool = False,
    has_image: bool = False,
    extra_cues: Iterable[str] | None = None,
) -> float:
    """根据单聊输入特征动态收敛防抖等待窗口，避免显式提问或完整句子空等。"""
    base = max(0.0, float(configured_sec))
    if base <= 0.3:
        return base
    if explicit_trigger or quoted_bot_hit:
        return 0.0
    if is_fast_track:
        return min(base, 0.3)
    clean_q = (question or "").strip()
    if has_image and len(clean_q) < 24:
        return min(base, 3.0)
    cue_hit = bool(DEFAULT_COMPLETE_QUESTION_CUE_RE.search(clean_q))
    if not cue_hit and extra_cues:
        cue_hit = any(str(c) in clean_q for c in extra_cues if str(c).strip())
    if len(clean_q) >= 14 and cue_hit:
        return min(base, 1.2)
    return min(base, 3.5)


def apply_deterministic_output_guardrails(reply: str, *, sanitize_fn: Any = None) -> str:
    """代码层确定性输出护栏：清洗意外泄漏的密钥字面量与重复触发词前缀。"""
    cleaned = SECRET_LEAK_RE.sub("[REDACTED_SECRET]", str(reply or "")).strip()
    if callable(sanitize_fn):
        cleaned = sanitize_fn(cleaned)
    return cleaned
