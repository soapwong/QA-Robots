"""基于环境变量凭据的只读 MySQL 驱动（避免明文密码落盘到 config.json）。"""

from __future__ import annotations

import os
import subprocess
from typing import Any

from .base import SqlDriver, SqlDriverError
from .mysql_login_path import parse_mysql_xml_rows


class MysqlDsnDriver(SqlDriver):
    name = "mysql-dsn"

    def execute(
        self,
        instance_cfg: dict[str, Any],
        schema: str,
        sql: str,
        *,
        timeout_sec: int = 60,
    ) -> list[dict[str, Any]]:
        host_env = str(instance_cfg.get("host_env") or "MYSQL_HOST").strip()
        port_env = str(instance_cfg.get("port_env") or "MYSQL_PORT").strip()
        user_env = str(instance_cfg.get("user_env") or "MYSQL_USER").strip()
        pass_env = str(instance_cfg.get("password_env") or "MYSQL_PASSWORD").strip()

        host = str(instance_cfg.get("host") or os.environ.get(host_env) or "127.0.0.1").strip()
        port = str(instance_cfg.get("port") or os.environ.get(port_env) or "3306").strip()
        user = str(instance_cfg.get("user") or os.environ.get(user_env) or "").strip()
        password = str(os.environ.get(pass_env) or "").strip()

        if not user:
            raise SqlDriverError(f"mysql-dsn 缺少用户名（请设置环境变量 {user_env} 或配置 user）")

        mysql_bin = os.environ.get("MYSQL_BIN", "mysql")
        env = dict(os.environ)
        if password:
            env["MYSQL_PWD"] = password

        cmd = [
            mysql_bin,
            f"--host={host}",
            f"--port={port}",
            f"--user={user}",
            f"--database={schema}",
            "--default-character-set=utf8mb4",
            "--xml",
            "--init-command=SET SESSION TRANSACTION READ ONLY",
            "-e",
            sql,
        ]
        res = subprocess.run(
            cmd,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            env=env,
        )
        if res.returncode != 0:
            err_msg = (res.stderr or res.stdout or "").strip()
            raise SqlDriverError(f"MySQL DSN 查询失败 (rc={res.returncode}): {err_msg[:400]}")
        return parse_mysql_xml_rows(res.stdout or "")
