#!/usr/bin/env python3
"""repo_autosync.py: 后台静默同步只读业务代码镜像（启动首同步 + 定时增量同步，避让在途排查任务）。"""

from __future__ import annotations

import os
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any, Callable

DEFAULT_AUTOSYNC_INTERVAL_MIN = 60
INITIAL_SYNC_DELAY_SEC = 12.0


def run_repo_autosync_once(
    bot_root: Path,
    *,
    log_fn: Callable[[str], None] | None = None,
) -> bool:
    script = bot_root / "tools" / "sync_repos.py"
    if not script.exists():
        return False
    env = dict(os.environ, QABOT_ROOT=str(bot_root))
    cmd = [sys.executable, str(script), "--defer-checkout-if-busy", "--non-blocking"]
    try:
        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=300, env=env)
        if res.returncode == 0:
            if log_fn:
                log_fn("REPO_AUTOSYNC_OK")
            return True
        if log_fn:
            detail = (res.stderr or res.stdout or "").strip()[:200]
            log_fn(f"REPO_AUTOSYNC_WARN rc={res.returncode} detail={detail}")
        return False
    except Exception as exc:
        if log_fn:
            log_fn(f"REPO_AUTOSYNC_ERR err={str(exc)[:200]}")
        return False


def start_repo_autosync_thread(
    stop_event: threading.Event,
    *,
    bot_root: Path,
    load_config_fn: Callable[[], dict[str, Any]],
    log_fn: Callable[[str], None] | None = None,
    initial_delay_sec: float = INITIAL_SYNC_DELAY_SEC,
) -> threading.Thread:
    def _loop() -> None:
        if stop_event.wait(max(0.1, float(initial_delay_sec))):
            return
        while not stop_event.is_set():
            try:
                cfg = load_config_fn()
            except Exception:
                cfg = {}
            raw_min = cfg.get("repo_auto_sync_interval_min")
            interval_min = DEFAULT_AUTOSYNC_INTERVAL_MIN if raw_min is None else int(raw_min or 0)
            if interval_min > 0:
                run_repo_autosync_once(bot_root, log_fn=log_fn)
                wait_sec = max(60.0, float(interval_min) * 60.0)
            else:
                wait_sec = 300.0
            if stop_event.wait(wait_sec):
                break

    t = threading.Thread(target=_loop, name="repo-autosync", daemon=True)
    t.start()
    return t
