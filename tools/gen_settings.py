#!/usr/bin/env python3
"""gen_settings.py: 生成 QABot（只读沙箱）的隔离 Claude Code settings.qabot.json。"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

BOT_ROOT = Path(os.environ.get("QABOT_ROOT") or Path(__file__).resolve().parent.parent).resolve()
CONFIG_PATH = BOT_ROOT / "config.json"
SETTINGS_OUT = BOT_ROOT / "runtime" / "qabot" / "claude-config" / "settings.qabot.json"

DWS_ALLOWED_PRODUCTS = ("doc", "wiki", "aitable", "sheet")
DWS_BLOCKED_PRODUCTS = (
    "mail",
    "calendar",
    "chat",
    "drive",
    "attendance",
    "minutes",
    "oa",
    "hrbrain",
    "contract",
    "todo",
    "report",
    "audit",
    "aisearch",
    "version",
    "schema",
    "profile",
)
DWS_BLOCKED_PREFIXES = ("auth ", "pat ")
DWS_BLOCKED_TOKENS = (
    "send",
    "reply",
    "delete",
    "create",
    "update",
    "write",
    "remove",
    "permission",
    "share",
    "move",
    "revert",
    "upload",
    "import",
    "download",
    "export",
    "audit",
    "sync",
    "set",
    "put",
    "post",
    "patch",
    "publish",
    "trigger",
    "exec",
    "approve",
    "reject",
    "cancel",
    "stop",
    "login",
    "logout",
)

RAW_DANGEROUS_BINARIES = [
    "git",
    "mysql",
    "mysqldump",
    "psql",
    "sqlite3",
    "redis-cli",
    "ssh",
    "scp",
    "sftp",
    "nc",
    "ncat",
    "socat",
    "open",
    "osascript",
    "curl",
    "wget",
    "rm",
    "rmdir",
    "mv",
    "cp",
    "chmod",
    "chown",
    "touch",
    "mkdir",
    "tee",
    "cat",
    "head",
    "tail",
    "sed",
    "awk",
    "python",
    "python3",
    "perl",
    "ruby",
    "php",
    "node",
    "sh",
    "bash",
    "zsh",
    "eval",
    "env",
    "printenv",
    "export",
]

HOME_DIR = str(Path.home())


def get_sensitive_path_patterns(bot_root: Path | None = None) -> list[str]:
    root = (bot_root or BOT_ROOT).resolve()
    return [
        "~/.dws/**",
        f"{HOME_DIR}/.dws/**",
        "~/.ssh/**",
        f"{HOME_DIR}/.ssh/**",
        "~/.claude/**",
        f"{HOME_DIR}/.claude/**",
        "~/.aws/**",
        f"{HOME_DIR}/.aws/**",
        "~/.kube/**",
        f"{HOME_DIR}/.kube/**",
        "~/.npmrc",
        f"{HOME_DIR}/.npmrc",
        "~/.pypirc",
        f"{HOME_DIR}/.pypirc",
        "~/.netrc",
        f"{HOME_DIR}/.netrc",
        "~/.mylogin.cnf",
        f"{HOME_DIR}/.mylogin.cnf",
        "**/.env",
        "**/.env.*",
        "**/*.env",
        "**/*.pem",
        "**/*.key",
        "//**/.env",
        "//**/.env.*",
        "//**/*.env",
        "//**/*.pem",
        "//**/*.key",
        f"{root}/.env",
        f"{root}/config.json",
        f"{root}/workspace.yaml",
        f"{root}/bridge/**",
        f"{root}/tools/**",
        f"{root}/scripts/**",
        f"{root}/bot-workspace/CLAUDE.md",
        f"{root}/runtime/**",
    ]


_WIN_DRIVE_RE = re.compile(r"^[A-Za-z]:[/\\]")
_TOKEN_SPLIT_RE = re.compile(r"[\s_\-]+")


def to_permission_path(pat: str) -> str:
    """Claude Code 权限规则中单个 `/` 开头表示相对 settings 文件目录，POSIX 绝对路径必须写成 `//`；Windows 盘符路径统一转换为 `/` 分隔符。"""
    if _WIN_DRIVE_RE.match(pat):
        return pat.replace("\\", "/")
    if pat.startswith("/") and not pat.startswith("//"):
        return "/" + pat
    return pat


def collect_allowed_read_roots(config: dict[str, Any], bot_root: Path | None = None) -> list[Path]:
    """收集只读沙箱允许 Read/Grep/Glob 访问的最小路径白名单根列表。"""
    root = (bot_root or BOT_ROOT).resolve()
    ws = (root / "bot-workspace").resolve()
    roots: list[Path] = []
    seen: set[str] = set()

    def _add(p: Path) -> None:
        resolved = p.resolve()
        key = str(resolved)
        if key not in seen:
            seen.add(key)
            roots.append(resolved)

    _add(ws)
    kb_link = ws / "kb"
    if kb_link.exists():
        _add(kb_link)
    kb_source = str((config or {}).get("kb_source") or "").strip()
    if kb_source:
        kb_src_path = Path(kb_source).expanduser()
        if kb_src_path.exists():
            _add(kb_src_path)
            adr_sibling = kb_src_path.resolve().parent / "adr"
            if adr_sibling.is_dir():
                _add(adr_sibling)

    skills_dir = ws / "skills"
    if skills_dir.is_dir() and not skills_dir.is_symlink():
        for child in sorted(skills_dir.iterdir(), key=lambda p: p.name):
            if not child.name.startswith(".") and child.exists():
                _add(child)
                if child.is_dir() and not child.is_symlink():
                    for sub in sorted(child.iterdir(), key=lambda p: p.name):
                        if not sub.name.startswith(".") and sub.is_symlink() and sub.exists():
                            _add(sub)

    return roots


def _resolve_dws_bin(config: dict[str, Any]) -> str:
    im_cfg = config.get("im") if isinstance(config.get("im"), dict) else {}
    raw = str(im_cfg.get("dws_bin") or os.environ.get("DWS_BIN") or "").strip()
    if raw:
        return raw
    return shutil.which("dws") or "dws"


def load_dws_readonly_paths(
    config: dict[str, Any] | None = None,
    *,
    schema_json: dict[str, Any] | None = None,
) -> list[str]:
    """从 `dws schema --all --format json` 提取纯文本业务域只读命令路径（仅限白名单产品）；dws 不可用时优雅返回空列表。"""
    if schema_json is None:
        dws_bin = _resolve_dws_bin(config or {})
        try:
            res = subprocess.run(
                [dws_bin, "schema", "--all", "--format", "json"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=30,
            )
        except (FileNotFoundError, OSError, subprocess.TimeoutExpired) as exc:
            print(f"[WARN] 未找到或无法调用 dws ({dws_bin}): {exc}，跳过 dws 只读文档白名单。", file=sys.stderr)
            return []
        raw = res.stdout or ""
        idx = raw.find("{")
        if idx == -1 or res.returncode != 0:
            print(f"[WARN] 无法解析 dws schema --all 输出，跳过 dws 只读文档白名单。", file=sys.stderr)
            return []
        schema_json = json.loads(raw[idx:])

    paths: list[str] = []
    for product in schema_json.get("products") or []:
        for tool in product.get("tools") or []:
            if tool.get("effect") != "read":
                continue
            cli_path = str(tool.get("cli_path") or "").strip()
            if not cli_path:
                continue
            lower = cli_path.lower()
            head = lower.split()[0]
            if head not in DWS_ALLOWED_PRODUCTS:
                continue
            if any(lower.startswith(p) for p in DWS_BLOCKED_PREFIXES):
                continue
            tokens = {t for t in _TOKEN_SPLIT_RE.split(lower) if t}
            if any(tok in tokens for tok in DWS_BLOCKED_TOKENS):
                continue
            paths.append(cli_path)

    for extra in ("dws doc info", "dws doc read"):
        short = extra[len("dws "):]
        if short not in paths:
            paths.append(short)

    return sorted(set(paths))


def build_settings(
    config: dict[str, Any],
    dws_read_paths: list[str] | None = None,
    *,
    bot_root: Path | None = None,
) -> dict[str, Any]:
    root = (bot_root or BOT_ROOT).resolve()
    sql_disabled = bool(config.get("sql_disabled", True))
    readonly_cli = config.get("readonly_cli") if isinstance(config.get("readonly_cli"), dict) else {}
    extra_allow_cmds = [str(c).strip() for c in (readonly_cli.get("allow_commands") or []) if str(c).strip()]
    extra_deny_cmds = [str(c).strip() for c in (readonly_cli.get("deny_commands") or []) if str(c).strip()]
    extra_deny_paths = [str(p).strip() for p in (readonly_cli.get("deny_paths") or []) if str(p).strip()]

    allow: list[str] = []
    for base in collect_allowed_read_roots(config, bot_root=root):
        b = to_permission_path(str(base))
        allow.extend([
            f"Read({b}/**)",
            f"Grep({b})",
            f"Grep({b}/)",
            f"Grep({b}/**)",
            f"Glob({b})",
            f"Glob({b}/)",
            f"Glob({b}/**)",
        ])

    allow.append("Bash(gitq *)")
    if not sql_disabled:
        allow.append("Bash(sqlq *)")
        allow.append("Bash(sqlx *)")

    for cmd in extra_allow_cmds:
        allow.append(f"Bash({cmd})")
        allow.append(f"Bash({cmd} *)")

    for sub in dws_read_paths or []:
        head = sub.strip().lower().split()[0] if sub.strip() else ""
        if head not in DWS_ALLOWED_PRODUCTS:
            continue
        allow.append(f"Bash(dws {sub})")
        allow.append(f"Bash(dws {sub} *)")

    deny: list[str] = [
        "Edit",
        "Write",
        "NotebookEdit",
        "Agent",
        "WebFetch",
        "WebSearch",
    ]
    if sql_disabled:
        deny.append("Bash(sqlq *)")
        deny.append("Bash(sqlx *)")

    for raw_cmd in [*RAW_DANGEROUS_BINARIES, *extra_deny_cmds]:
        deny.append(f"Bash({raw_cmd})")
        deny.append(f"Bash({raw_cmd} *)")

    # 若启用了 dws 相关特性，封堵危险全局参数与写/私密产品
    im_cfg = config.get("im") if isinstance(config.get("im"), dict) else {}
    if dws_read_paths or im_cfg.get("adapter") == "dingtalk_dws":
        deny.extend([
            "Bash(dws chat message send *)",
            "Bash(dws chat message reply *)",
            "Bash(dws auth)",
            "Bash(dws auth *)",
            "Bash(dws --profile)",
            "Bash(dws --profile *)",
            "Bash(dws --profile=*)",
            "Bash(dws * --profile *)",
            "Bash(dws * --profile=*)",
            "Bash(dws * --output *)",
            "Bash(dws * --output=*)",
            "Bash(dws * -o *)",
            "Bash(dws * --client-id *)",
            "Bash(dws * --client-id=*)",
            "Bash(dws * --client-secret *)",
            "Bash(dws * --client-secret=*)",
            "Bash(dws * auth *)",
            "Bash(dws * send *)",
            "Bash(dws * reply *)",
            "Bash(dws * delete *)",
            "Bash(dws * create *)",
            "Bash(dws * download *)",
            "Bash(dws * export *)",
            "Bash(dws * audit *)",
        ])
        for blocked_prod in DWS_BLOCKED_PRODUCTS:
            deny.append(f"Bash(dws {blocked_prod})")
            deny.append(f"Bash(dws {blocked_prod} *)")

    for pat in [*get_sensitive_path_patterns(root), *extra_deny_paths]:
        rule_pat = to_permission_path(pat)
        deny.append(f"Read({rule_pat})")
        deny.append(f"Grep({rule_pat})")
        deny.append(f"Glob({rule_pat})")

    for wait_cmd in ("sleep", "until", "while"):
        deny.append(f"Bash({wait_cmd})")
        deny.append(f"Bash({wait_cmd} *)")

    return {
        "permissions": {
            "defaultMode": "dontAsk",
            "allow": allow,
            "deny": deny,
        }
    }


def generate_settings_file(bot_root: Path | None = None) -> Path:
    root = (bot_root or BOT_ROOT).resolve()
    cfg_path = root / "config.json"
    cfg = json.loads(cfg_path.read_text(encoding="utf-8")) if cfg_path.exists() else {}
    im_cfg = cfg.get("im") if isinstance(cfg.get("im"), dict) else {}
    dws_reads: list[str] = []
    if im_cfg.get("adapter") == "dingtalk_dws" and bool(im_cfg.get("dws_readonly_docs_enabled", False)):
        dws_reads = load_dws_readonly_paths(cfg)
    settings = build_settings(cfg, dws_reads, bot_root=root)
    out_path = root / "runtime" / "qabot" / "claude-config" / "settings.qabot.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(settings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(
        f"已生成 {out_path} | dws 只读文档命令: {len(dws_reads)} 条 | "
        f"allow: {len(settings['permissions']['allow'])} | deny: {len(settings['permissions']['deny'])} | "
        f"sql_disabled={bool(cfg.get('sql_disabled', True))}"
    )
    return out_path


def main() -> int:
    generate_settings_file(BOT_ROOT)
    return 0


if __name__ == "__main__":
    sys.exit(main())
