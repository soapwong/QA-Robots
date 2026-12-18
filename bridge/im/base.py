"""IM 渠道适配器抽象层：将桥接引擎与具体 IM CLI/SDK（钉钉 dws、飞书、企微、Slack、Webhook 等）完全解耦。"""

from __future__ import annotations

import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator


@dataclass
class IncomingEvent:
    """标准化入站 IM 消息事件。"""

    event_id: str
    message_id: str
    conversation_id: str
    is_direct: bool
    sender_id: str
    sender_user_id: str
    sender_name: str
    content: str
    quoted_content: str = ""
    quoted_message_id: str = ""
    channel_profile: str = ""
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class ReplyTarget:
    """标准化回复目标上下文。"""

    conversation_id: str
    is_direct: bool
    sender_id: str = ""
    sender_user_id: str = ""
    sender_name: str = ""
    ref_msg_id: str = ""
    profile: str = ""


@dataclass
class SendResult:
    """IM 发送结果。"""

    message_id: str = ""
    async_task_id: str = ""


@dataclass
class ChatMessage:
    """标准化历史聊天记录条目。"""

    message_id: str
    time_str: str
    timestamp: float
    sender: str
    sender_id: str
    role: str  # "peer" | "bot" | "owner_human" | "owner_tool"
    text: str
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "time": self.time_str,
            "timestamp": self.timestamp,
            "sender": self.sender,
            "sender_id": self.sender_id,
            "role": self.role,
            "text": self.text,
            **self.extra,
        }


@dataclass(frozen=True)
class StreamSpec:
    """单个事件监听流描述。"""

    tag: str
    command: list[str] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


class IMAdapterError(RuntimeError):
    """IM 渠道执行异常。"""


class IMAdapter(ABC):
    """IM 适配器抽象基类。"""

    name: str = "base"

    @abstractmethod
    def build_stream_specs(self, cfg: dict[str, Any]) -> list[StreamSpec]:
        """根据配置构造需要启动的入站事件监听流清单。"""

    def compute_stream_signature(self, cfg: dict[str, Any]) -> str:
        """返回用于判断是否需要重启监听流的配置签名。"""
        import hashlib
        import json

        specs = [
            {"tag": s.tag, "command": s.command, "metadata": s.metadata}
            for s in self.build_stream_specs(cfg)
        ]
        return hashlib.sha256(json.dumps(specs, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:16]

    @abstractmethod
    def iter_events(
        self,
        spec: StreamSpec,
        stop_event: threading.Event,
        *,
        log_fn: Callable[[str], None],
    ) -> Iterator[IncomingEvent]:
        """持续产出标准化的 IncomingEvent（内部处理重连与退避，直到 stop_event 被设置）。"""

    @abstractmethod
    def send_text(
        self,
        target: ReplyTarget,
        content: str,
        *,
        kind: str = "reply",
    ) -> SendResult:
        """向群聊或单聊发送文本消息（支持引用回复）。"""

    def update_text(self, target: ReplyTarget, message_id: str, content: str) -> bool:
        """原地更新已发送的消息文本；不支持消息编辑的渠道返回 False。"""
        return False

    def send_file(self, target: ReplyTarget, file_path: Path) -> SendResult:
        """向会话发送附件文件；不支持文件发送的适配器可抛出 NotImplementedError。"""
        raise NotImplementedError(f"{self.name} 适配器暂不支持发送文件: {file_path.name}")

    def resolve_profile(self, cfg: dict[str, Any], *, conv_id: str, sender_id: str, sender_user_id: str, is_direct: bool) -> str:
        """根据配置解析当前会话/发送人对应的渠道身份标识（如多账号 profile）。"""
        return ""

    def fetch_recent_messages(
        self,
        target: ReplyTarget,
        *,
        limit: int = 10,
        exclude_msg_ids: set[str] | None = None,
        ack_text: str = "",
        bot_name: str = "QABot",
        sent_store: Any = None,
        timeout_sec: int = 8,
    ) -> list[ChatMessage]:
        """拉取当前会话近期消息历史；默认降级返回空列表。"""
        return []

    def extract_image_refs(self, text: str) -> list[str]:
        """从文本中提取图片资源引用 ID 列表。"""
        return []

    def replace_image_refs(self, text: str, render: Callable[[str], str]) -> str:
        """将文本中的图片占位符替换为预识别结果。"""
        return (text or "").strip()

    def download_image(self, target: ReplyTarget, media_id: str, dest_dir: Path) -> Path:
        """下载聊天图片到本地临时目录。"""
        raise NotImplementedError(f"{self.name} 适配器不支持图片下载")

    def fetch_channel_messages_for_date(
        self,
        channel_id: str,
        target_date: str,
        *,
        profile: str = "",
        timeout_sec: int = 120,
    ) -> dict[str, Any]:
        """按自然日拉取群聊历史消息（供定时告警巡检使用）。"""
        raise NotImplementedError(f"{self.name} 适配器不支持按日拉取群历史消息")
