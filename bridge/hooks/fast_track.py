"""FastTrack Hook：确定性高频查询直通车插件接口与动态加载器。"""

from __future__ import annotations

import importlib.util
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable


@dataclass
class FastTrackContext:
    bot_root: Path
    tools_dir: Path
    cfg: dict[str, Any]
    task_id: str = ""
    quoted_text: str = ""
    is_direct: bool = False
    sender_name: str = ""


@dataclass
class FastTrackResult:
    kind: str
    reply: str
    meta: dict[str, Any] = field(default_factory=dict)


class FastTrackPlugin(ABC):
    """高频确定性请求直通车插件基类（可绕过完整 LLM 推理直接给出秒回结果）。"""

    name: str = "fast_track"

    @abstractmethod
    def match(self, question: str, ctx: FastTrackContext) -> bool:
        """判断当前提问是否命中该直通车。"""

    @abstractmethod
    def execute(self, question: str, ctx: FastTrackContext) -> FastTrackResult | None:
        """执行直通车查询并返回 FastTrackResult；若不适用可返回 None 回退主流程。"""


def _load_plugins_from_dir(directory: Path, base_cls: type[Any], *, log_fn: Callable[[str], None] | None = None) -> list[Any]:
    plugins: list[Any] = []
    if not directory.is_dir():
        return plugins
    for file_path in sorted(directory.glob("*.py"), key=lambda p: p.name):
        if file_path.name.startswith("_"):
            continue
        mod_name = f"qabot_domain_ft_{file_path.stem}"
        try:
            spec = importlib.util.spec_from_file_location(mod_name, str(file_path))
            if spec is None or spec.loader is None:
                continue
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            if hasattr(mod, "register") and callable(mod.register):
                items = mod.register() or []
                for item in items:
                    if isinstance(item, base_cls):
                        plugins.append(item)
            elif hasattr(mod, "PLUGIN") and isinstance(mod.PLUGIN, base_cls):
                plugins.append(mod.PLUGIN)
            else:
                for attr in vars(mod).values():
                    if isinstance(attr, type) and issubclass(attr, base_cls) and attr is not base_cls:
                        plugins.append(attr())
        except Exception as exc:
            if log_fn is not None:
                log_fn(f"FAST_TRACK_LOAD_ERR file={file_path.name} err={exc!r}")
    return plugins


class FastTrackRegistry:
    """FastTrack 插件注册表。"""

    def __init__(self, plugins: list[FastTrackPlugin] | None = None) -> None:
        self._plugins: list[FastTrackPlugin] = list(plugins or [])

    def register(self, plugin: FastTrackPlugin) -> None:
        self._plugins.append(plugin)

    @property
    def plugins(self) -> list[FastTrackPlugin]:
        return list(self._plugins)

    @classmethod
    def from_domain_dir(
        cls,
        domain_dir: Path | None,
        *,
        log_fn: Callable[[str], None] | None = None,
    ) -> "FastTrackRegistry":
        if domain_dir is None:
            return cls([])
        loaded = _load_plugins_from_dir(domain_dir / "fast_tracks", FastTrackPlugin, log_fn=log_fn)
        return cls(loaded)

    def match_any(self, question: str, ctx: FastTrackContext) -> bool:
        for plugin in self._plugins:
            try:
                if plugin.match(question, ctx):
                    return True
            except Exception:
                continue
        return False

    def try_execute(
        self,
        question: str,
        ctx: FastTrackContext,
        *,
        log_fn: Callable[[str], None] | None = None,
    ) -> FastTrackResult | None:
        for plugin in self._plugins:
            try:
                if not plugin.match(question, ctx):
                    continue
                res = plugin.execute(question, ctx)
                if res is not None:
                    return res
            except Exception as exc:
                if log_fn is not None:
                    log_fn(f"FAST_TRACK_EXEC_ERR plugin={plugin.name} err={exc!r}")
        return None
