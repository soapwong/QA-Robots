#!/usr/bin/env python3
"""sync_repos.py: 从本地主工作区同步只读业务代码副本到 bot-workspace/repos/。"""

from __future__ import annotations

import argparse
import datetime as dt
try:
    import fcntl
except ImportError:
    fcntl = None  # type: ignore[assignment]
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

BOT_ROOT = Path(os.environ.get("QABOT_ROOT") or Path(__file__).resolve().parent.parent).resolve()
CONFIG_PATH = BOT_ROOT / "config.json"
RUNTIME_DIR = BOT_ROOT / "runtime"
LOCK_PATH = RUNTIME_DIR / "repo-sync.lock"
TASKS_PATH = RUNTIME_DIR / "bridge-tasks.json"
REPOS_DIR = BOT_ROOT / "bot-workspace" / "repos"
SYNC_STATUS_PATH = REPOS_DIR / "SYNC_STATUS"

MAX_EXTRA_BRANCHES = 5
DEFAULT_EXTRA_PATTERNS = ["release/*", "test/*"]


def run_git(repo_dir: Path, args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "--no-pager", "-C", str(repo_dir), *args],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=check,
    )


def detect_default_branch(src_repo: Path) -> str:
    res = run_git(src_repo, ["symbolic-ref", "--quiet", "refs/remotes/origin/HEAD"], check=False)
    ref = res.stdout.strip()
    if ref.startswith("refs/remotes/origin/"):
        return ref[len("refs/remotes/origin/"):]
    for candidate in ("master", "main"):
        chk = run_git(src_repo, ["show-ref", "--verify", "--quiet", f"refs/remotes/origin/{candidate}"], check=False)
        if chk.returncode == 0:
            return candidate
    return "master"


def list_recent_origin_branches(src_repo: Path, pattern: str, limit: int) -> list[str]:
    res = run_git(
        src_repo,
        [
            "for-each-ref",
            "--sort=-committerdate",
            f"--count={limit}",
            "--format=%(refname)",
            f"refs/remotes/origin/{pattern}",
        ],
        check=False,
    )
    if res.returncode != 0:
        return []
    return [line.strip() for line in res.stdout.splitlines() if line.strip()]


def has_active_bridge_tasks(tasks_path: Path = TASKS_PATH) -> bool:
    if not tasks_path.exists():
        return False
    try:
        data = json.loads(tasks_path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return False
        pid = int(data.get("pid") or 0)
        if pid > 0:
            try:
                os.kill(pid, 0)
            except OSError:
                return False
        active = data.get("active")
        return isinstance(active, list) and len(active) > 0
    except Exception:
        return False


def sync_one_repo(
    src_root: Path,
    repo_name: str,
    *,
    allow_checkout: bool = True,
    extra_patterns: list[str] | None = None,
) -> dict[str, Any]:
    src_repo = src_root / repo_name
    dst_repo = REPOS_DIR / repo_name
    result: dict[str, Any] = {"repo": repo_name, "source": str(src_repo), "status": "ok", "warnings": []}

    if not (src_repo / ".git").exists():
        result["status"] = "missing_source"
        result["warnings"].append("源仓库不存在或非 Git 目录")
        return result

    fetch_res = run_git(src_repo, ["fetch", "origin", "--prune"], check=False)
    if fetch_res.returncode != 0:
        err = (fetch_res.stderr or fetch_res.stdout or "").strip()
        result["warnings"].append(f"源仓库 git fetch origin 失败（已使用本地缓存 refs）: {err[:200]}")

    default_branch = detect_default_branch(src_repo)
    default_remote_ref = f"refs/remotes/origin/{default_branch}"

    if not (dst_repo / ".git").exists():
        if dst_repo.exists():
            result["status"] = "invalid_target"
            result["warnings"].append("目标路径已存在但非 Git 仓库")
            return result
        subprocess.run(
            ["git", "clone", "--no-checkout", str(src_repo), str(dst_repo)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=True,
        )

    rem_check = run_git(dst_repo, ["remote", "get-url", "src"], check=False)
    if rem_check.returncode == 0:
        run_git(dst_repo, ["remote", "set-url", "src", str(src_repo)])
    else:
        run_git(dst_repo, ["remote", "add", "src", str(src_repo)])

    old_refs = run_git(dst_repo, ["for-each-ref", "--format=%(refname)", "refs/remotes/src/"], check=False)
    for old_ref in old_refs.stdout.splitlines():
        old_ref = old_ref.strip()
        if old_ref:
            run_git(dst_repo, ["update-ref", "-d", old_ref], check=False)

    refspecs: list[str] = [f"+{default_remote_ref}:refs/remotes/src/master"]
    patterns = extra_patterns if extra_patterns is not None else DEFAULT_EXTRA_PATTERNS
    for pattern in patterns:
        pat = str(pattern or "").strip()
        if not pat:
            continue
        for ref in list_recent_origin_branches(src_repo, pat, MAX_EXTRA_BRANCHES):
            short = ref[len("refs/remotes/origin/"):]
            refspecs.append(f"+{ref}:refs/remotes/src/{short}")

    run_git(dst_repo, ["fetch", "--no-tags", "src", *refspecs])
    has_head = run_git(dst_repo, ["rev-parse", "--verify", "--quiet", "HEAD"], check=False).returncode == 0
    if allow_checkout or not has_head:
        run_git(dst_repo, ["checkout", "--detach", "--force", "refs/remotes/src/master"])
        run_git(dst_repo, ["clean", "-fdx"])
        result["checkout_deferred"] = False
    else:
        result["checkout_deferred"] = True
        result["warnings"].append("存在进行中的排查任务，已仅同步 src/* 远端 refs，延后切换 master 工作树")

    sha_res = run_git(dst_repo, ["rev-parse", "--short", "HEAD"])
    date_res = run_git(dst_repo, ["log", "-1", "--format=%cs %s", "HEAD"])
    result["default_branch"] = default_branch
    result["head_sha"] = sha_res.stdout.strip()
    result["head_subject"] = date_res.stdout.strip()
    result["synced_refs"] = len(refspecs)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="同步只读业务代码副本到 bot-workspace/repos/")
    parser.add_argument(
        "--defer-checkout-if-busy",
        action="store_true",
        help="若当前有进行中的排查任务，仅抓取最新 refs，延后 checkout master",
    )
    parser.add_argument(
        "--non-blocking",
        action="store_true",
        help="若已有另一个 sync_repos 进程持有锁，直接跳过退出 0",
    )
    args = parser.parse_args(argv)

    if not CONFIG_PATH.exists():
        print(f"未找到配置文件 {CONFIG_PATH}，跳过仓库同步。")
        return 0

    cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    raw_root = str(cfg.get("source_repos_root") or "").strip()
    repos: list[str] = [str(r).strip() for r in (cfg.get("repos") or []) if str(r).strip()]
    if not raw_root or not repos:
        print("config.json 未配置 source_repos_root 或 repos，跳过仓库同步。")
        return 0

    src_root = Path(raw_root).expanduser().resolve()
    extra_patterns = [str(p) for p in (cfg.get("extra_branch_patterns") or DEFAULT_EXTRA_PATTERNS)]

    RUNTIME_DIR.mkdir(parents=True, exist_ok=True)
    with LOCK_PATH.open("w", encoding="utf-8") as lf:
        if fcntl is not None:
            lock_flags = fcntl.LOCK_EX | (fcntl.LOCK_NB if args.non_blocking else 0)
            try:
                fcntl.flock(lf.fileno(), lock_flags)
            except BlockingIOError:
                print("已有另一个 sync_repos 进程正在运行，本次跳过。")
                return 0

        REPOS_DIR.mkdir(parents=True, exist_ok=True)
        allow_checkout = True
        if args.defer_checkout_if_busy and has_active_bridge_tasks():
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline and has_active_bridge_tasks():
                time.sleep(1.0)
            allow_checkout = not has_active_bridge_tasks()

        now_str = dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        records: list[dict[str, Any]] = []
        for repo in repos:
            try:
                rec = sync_one_repo(
                    src_root,
                    repo,
                    allow_checkout=allow_checkout,
                    extra_patterns=extra_patterns,
                )
            except Exception as exc:
                rec = {"repo": repo, "source": str(src_root / repo), "status": "error", "warnings": [str(exc)]}
            records.append(rec)

        lines = [
            f"# SYNC_STATUS (updated at {now_str})",
            f"# source_repos_root: {src_root}",
            "",
        ]
        for rec in records:
            if rec["status"] == "ok":
                lines.append(
                    f"- {rec['repo']}: OK | src/master ({rec['default_branch']}) @ {rec['head_sha']} | {rec['head_subject']}"
                )
            else:
                lines.append(f"- {rec['repo']}: {rec['status']} | {'; '.join(rec.get('warnings') or [])}")
            for w in rec.get("warnings") or []:
                if rec["status"] == "ok":
                    lines.append(f"  [WARN] {w}")

        SYNC_STATUS_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print("\n".join(lines))
        return 0 if any(r["status"] == "ok" for r in records) else 1


if __name__ == "__main__":
    sys.exit(main())
