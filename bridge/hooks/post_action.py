"""PostAction Hook：答后受控动作/预填插件接口、异步队列与台账记录器。"""

from __future__ import annotations

import datetime as dt
try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]
import importlib.util
import json
import os
import subprocess
import threading
import time
import uuid
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

MAX_LEDGER_ITEMS = 60


@dataclass
class PostActionContext:
    bot_root: Path
    tools_dir: Path
    cfg: dict[str, Any]
    action_cfg: dict[str, Any]
    source_label: str = ""
    requester: str = ""
    quoted_text: str = ""
    fast_track_meta: dict[str, Any] = field(default_factory=dict)


@dataclass
class PostActionResult:
    action_name: str
    status: str  # e.g. "prefilled", "skipped_cooldown", "skipped_disabled", "failed", "already_done"
    targets_label: str = ""
    title: str = ""
    target_url: str = ""
    copy_payload: str = ""
    notice_text: str = ""
    error: str = ""
    extra: dict[str, Any] = field(default_factory=dict)


class PostActionPlugin(ABC):
    """答后受控动作插件基类（只允许生成人工确认草稿/预填，禁止自动提交写操作）。"""

    name: str = "post_action"

    @abstractmethod
    def match(self, question: str, reply: str, ctx: PostActionContext) -> dict[str, Any] | None:
        """判断是否触发该后置动作，返回参数字典或 None。"""

    @abstractmethod
    def run(self, match_payload: dict[str, Any], ctx: PostActionContext) -> PostActionResult:
        """执行受控动作并返回结构化结果。"""


def run_controlled_script(
    script_path: Path,
    args: list[str],
    *,
    bot_root: Path,
    timeout_sec: int = 90,
) -> dict[str, Any]:
    """在隔离环境中运行受控预填脚本并解析其末尾 JSON 输出。"""
    if not script_path.is_file():
        return {"ok": False, "status": "script_missing", "error": f"脚本不存在: {script_path}"}
    env = dict(os.environ, QABOT_ROOT=str(bot_root))
    try:
        res = subprocess.run(
            [str(script_path), *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            env=env,
        )
    except Exception as exc:
        return {"ok": False, "status": "exec_error", "error": str(exc)[:240]}
    raw = (res.stdout or "").strip()
    idx = raw.find("{")
    if idx != -1:
        try:
            obj = json.loads(raw[idx:])
            if isinstance(obj, dict):
                return obj
        except Exception:
            pass
    return {
        "ok": res.returncode == 0,
        "status": "unknown" if res.returncode == 0 else "exec_failed",
        "error": (res.stderr or raw)[:240],
    }


class PostActionLedger:
    """持久化受控后置动作台账（runtime/post-actions-ledger.json）。"""

    def __init__(self, state_path: Path) -> None:
        self._path = state_path
        self._lock_path = state_path.with_suffix(".lock")
        self._mem_lock = threading.Lock()

    def _read_unlocked(self) -> dict[str, Any]:
        if not self._path.exists():
            return {"updated_at": None, "items": []}
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("items"), list):
                return data
        except Exception:
            pass
        return {"updated_at": None, "items": []}

    def _write_unlocked(self, data: dict[str, Any]) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        data["updated_at"] = int(time.time() * 1000)
        items = data.get("items") or []
        if len(items) > MAX_LEDGER_ITEMS:
            data["items"] = items[:MAX_LEDGER_ITEMS]
        tmp = self._path.with_name(f"{self._path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp, self._path)

    def count_recent_for_action(self, action_name: str, *, window_sec: float) -> tuple[int, float]:
        """返回 `(窗口内触发次数, 最近一次触发 timestamp_sec)`。"""
        now_sec = time.time()
        cutoff = now_sec - max(0.0, float(window_sec))
        cnt = 0
        latest_sec = 0.0
        with self._mem_lock:
            data = self._read_unlocked()
            for it in data.get("items") or []:
                if not isinstance(it, dict) or it.get("action") != action_name:
                    continue
                if str(it.get("raw_status") or "").startswith("skipped_"):
                    continue
                ts_sec = float(it.get("created_at") or 0) / 1000.0
                if ts_sec > latest_sec:
                    latest_sec = ts_sec
                if ts_sec >= cutoff:
                    cnt += 1
        return cnt, latest_sec

    def record(
        self,
        res: PostActionResult,
        *,
        source_label: str,
        requester: str,
    ) -> dict[str, Any]:
        raw_status = str(res.status or "")
        if raw_status == "prefilled":
            ui_status = "waiting_confirm"
        elif raw_status.startswith("already_"):
            ui_status = "already_done"
        elif raw_status == "skipped_cooldown":
            ui_status = "cooldown"
        elif raw_status.startswith("skipped_"):
            ui_status = "skipped"
        else:
            ui_status = "failed"

        now_ms = int(time.time() * 1000)
        entry = {
            "id": f"pa-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}",
            "action": res.action_name,
            "title": res.title or res.action_name,
            "targets": res.targets_label,
            "target_url": res.target_url,
            "source": source_label,
            "requester": requester,
            "raw_status": raw_status,
            "status": ui_status,
            "copy_payload": res.copy_payload,
            "error": str(res.error or "")[:240],
            "created_at": now_ms,
            "updated_at": now_ms,
        }
        with self._mem_lock:
            self._lock_path.parent.mkdir(parents=True, exist_ok=True)
            with self._lock_path.open("a+", encoding="utf-8") as lf:
                if fcntl is not None:
                    fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
                try:
                    data = self._read_unlocked()
                    items = list(data.get("items") or [])
                    items.insert(0, entry)
                    data["items"] = items
                    self._write_unlocked(data)
                finally:
                    if fcntl is not None:
                        fcntl.flock(lf.fileno(), fcntl.LOCK_UN)
        return entry


class AsyncPostActionQueue:
    """单线程异步后置动作队列：确保主回复先发出，不阻塞提问人等待。"""

    def __init__(self) -> None:
        self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="async-post-action")

    def submit(self, fn: Callable[[], Any]) -> None:
        self._pool.submit(fn)

    def shutdown(self, wait: bool = False) -> None:
        self._pool.shutdown(wait=wait)


class PostActionRegistry:
    """PostAction 插件注册表与冷却/限流调度器。"""

    def __init__(self, plugins: list[PostActionPlugin] | None = None) -> None:
        self._plugins: list[PostActionPlugin] = list(plugins or [])

    def register(self, plugin: PostActionPlugin) -> None:
        self._plugins.append(plugin)

    @property
    def plugins(self) -> list[PostActionPlugin]:
        return list(self._plugins)

    @classmethod
    def from_domain_dir(
        cls,
        domain_dir: Path | None,
        *,
        log_fn: Callable[[str], None] | None = None,
    ) -> "PostActionRegistry":
        if domain_dir is None:
            return cls([])
        directory = domain_dir / "post_actions"
        plugins: list[PostActionPlugin] = []
        if not directory.is_dir():
            return cls(plugins)
        for file_path in sorted(directory.glob("*.py"), key=lambda p: p.name):
            if file_path.name.startswith("_"):
                continue
            mod_name = f"qabot_domain_pa_{file_path.stem}"
            try:
                spec = importlib.util.spec_from_file_location(mod_name, str(file_path))
                if spec is None or spec.loader is None:
                    continue
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)
                if hasattr(mod, "register") and callable(mod.register):
                    for item in mod.register() or []:
                        if isinstance(item, PostActionPlugin):
                            plugins.append(item)
                elif hasattr(mod, "PLUGIN") and isinstance(mod.PLUGIN, PostActionPlugin):
                    plugins.append(mod.PLUGIN)
                else:
                    for attr in vars(mod).values():
                        if isinstance(attr, type) and issubclass(attr, PostActionPlugin) and attr is not PostActionPlugin:
                            plugins.append(attr())
            except Exception as exc:
                if log_fn is not None:
                    log_fn(f"POST_ACTION_LOAD_ERR file={file_path.name} err={exc!r}")
        return cls(plugins)

    def run_matching(
        self,
        question: str,
        reply: str,
        *,
        bot_root: Path,
        tools_dir: Path,
        cfg: dict[str, Any],
        ledger: PostActionLedger,
        source_label: str = "",
        requester: str = "",
        quoted_text: str = "",
        fast_track_meta: dict[str, Any] | None = None,
        log_fn: Callable[[str], None] | None = None,
    ) -> list[PostActionResult]:
        results: list[PostActionResult] = []
        actions_cfg = cfg.get("post_actions") if isinstance(cfg.get("post_actions"), dict) else {}

        for plugin in self._plugins:
            acfg = dict(actions_cfg.get(plugin.name) or {}) if isinstance(actions_cfg.get(plugin.name), dict) else {}
            if not bool(acfg.get("enabled", False)):
                continue
            ctx = PostActionContext(
                bot_root=bot_root,
                tools_dir=tools_dir,
                cfg=cfg,
                action_cfg=acfg,
                source_label=source_label,
                requester=requester,
                quoted_text=quoted_text,
                fast_track_meta=dict(fast_track_meta or {}),
            )
            try:
                payload = plugin.match(question, reply, ctx)
                if not payload:
                    continue

                cooldown_sec = float(acfg.get("cooldown_sec") or 0)
                max_per_hour = int(acfg.get("max_per_hour") or 0)
                cnt_1h, latest_sec = ledger.count_recent_for_action(plugin.name, window_sec=3600.0)
                if cooldown_sec > 0 and latest_sec > 0 and (time.time() - latest_sec) < cooldown_sec:
                    res = PostActionResult(
                        action_name=plugin.name,
                        status="skipped_cooldown",
                        title=plugin.name,
                    )
                    ledger.record(res, source_label=source_label, requester=requester)
                    results.append(res)
                    continue
                if max_per_hour > 0 and cnt_1h >= max_per_hour:
                    res = PostActionResult(
                        action_name=plugin.name,
                        status="skipped_rate_limit",
                        title=plugin.name,
                    )
                    ledger.record(res, source_label=source_label, requester=requester)
                    results.append(res)
                    continue

                res = plugin.run(payload, ctx)
                ledger.record(res, source_label=source_label, requester=requester)
                results.append(res)
            except Exception as exc:
                if log_fn is not None:
                    log_fn(f"POST_ACTION_EXEC_ERR plugin={plugin.name} err={exc!r}")
                res = PostActionResult(
                    action_name=plugin.name,
                    status="failed",
                    error=str(exc)[:240],
                )
                ledger.record(res, source_label=source_label, requester=requester)
                results.append(res)
        return results
