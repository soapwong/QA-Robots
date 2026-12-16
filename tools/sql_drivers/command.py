"""通用外部 CLI 命令只读 SQL 驱动（可用于对接企业内部数据库网关 CLI）。"""

from __future__ import annotations

import json
import subprocess
from typing import Any

from .base import SqlDriver, SqlDriverError


def _parse_command_json_output(stdout: str) -> Any:
    text = (stdout or "").strip()
    if not text:
        raise SqlDriverError("外部 SQL 命令返回空输出")
    obj_idx = text.find("{")
    arr_idx = text.find("[")
    candidates = [i for i in (obj_idx, arr_idx) if i >= 0]
    if not candidates:
        raise SqlDriverError(f"外部 SQL 命令未返回 JSON: {text[:300]}")
    start = min(candidates)
    return json.loads(text[start:])


class CommandSqlDriver(SqlDriver):
    name = "command"

    def execute(
        self,
        instance_cfg: dict[str, Any],
        schema: str,
        sql: str,
        *,
        timeout_sec: int = 60,
    ) -> list[dict[str, Any]]:
        raw_tpl = instance_cfg.get("command")
        if not isinstance(raw_tpl, list) or not raw_tpl:
            raise SqlDriverError("command 驱动必须在实例配置中提供非空 command 数组模板")

        instance_val = str(instance_cfg.get("instance") or "").strip()
        subst = {
            "instance": instance_val,
            "schema": schema,
            "sql": sql,
        }
        cmd: list[str] = []
        for token in raw_tpl:
            s = str(token)
            for k, v in subst.items():
                s = s.replace("{" + k + "}", v)
            cmd.append(s)

        res = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
        )
        combined = (res.stdout or "").strip() or (res.stderr or "").strip()
        try:
            payload = _parse_command_json_output(res.stdout or "")
        except Exception as exc:
            raise SqlDriverError(f"外部 SQL 命令调用失败 (rc={res.returncode}): {combined[:400]}") from exc

        if isinstance(payload, list):
            return [row for row in payload if isinstance(row, dict)]
        if isinstance(payload, dict):
            if payload.get("ok") is False:
                err = payload.get("error") or {}
                err_msg = err.get("message") if isinstance(err, dict) else str(err or payload.get("message") or "")
                raise SqlDriverError(err_msg or json.dumps(payload, ensure_ascii=False)[:300])
            data = payload.get("data")
            if isinstance(data, list):
                return [row for row in data if isinstance(row, dict)]
            raise SqlDriverError("外部 SQL 命令返回的 JSON 对象缺少数组字段 data")
        raise SqlDriverError(f"外部 SQL 命令返回了不支持的 JSON 结构: {type(payload).__name__}")
