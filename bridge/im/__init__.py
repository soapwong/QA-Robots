"""IM 适配器注册表与工厂函数。"""

from __future__ import annotations

import importlib
from typing import Any, Callable

from .base import ChatMessage, IMAdapter, IMAdapterError, IncomingEvent, ReplyTarget, SendResult, StreamSpec
from .dingtalk_dws import DingTalkDwsAdapter
from .webhook_example import WebhookAdapter

AdapterFactory = Callable[[dict[str, Any] | None], IMAdapter]

ADAPTER_REGISTRY: dict[str, AdapterFactory] = {
    DingTalkDwsAdapter.name: DingTalkDwsAdapter,
    WebhookAdapter.name: WebhookAdapter,
}


def register_im_adapter(name: str, factory: AdapterFactory) -> None:
    ADAPTER_REGISTRY[name.strip().lower()] = factory


def create_im_adapter(cfg: dict[str, Any] | None = None) -> IMAdapter:
    c = cfg or {}
    im_cfg = c.get("im") if isinstance(c.get("im"), dict) else {}
    raw_name = str(im_cfg.get("adapter") or DingTalkDwsAdapter.name).strip()
    key = raw_name.lower()
    if key in ADAPTER_REGISTRY:
        return ADAPTER_REGISTRY[key](c)
    if ":" in raw_name:
        mod_path, cls_name = raw_name.split(":", 1)
        mod = importlib.import_module(mod_path.strip())
        cls = getattr(mod, cls_name.strip())
        instance = cls(c)
        if not isinstance(instance, IMAdapter):
            raise IMAdapterError(f"{raw_name} 未继承 IMAdapter")
        return instance
    raise IMAdapterError(f"未知的 IM 适配器 `{raw_name}`，可用适配器：{', '.join(sorted(ADAPTER_REGISTRY))}")


__all__ = [
    "ADAPTER_REGISTRY",
    "ChatMessage",
    "DingTalkDwsAdapter",
    "IMAdapter",
    "IMAdapterError",
    "IncomingEvent",
    "ReplyTarget",
    "SendResult",
    "StreamSpec",
    "WebhookAdapter",
    "create_im_adapter",
    "register_im_adapter",
]
