"""基于 `mysql --login-path=... --xml` 的只读 MySQL 驱动。"""

from __future__ import annotations

import os
import re
import subprocess
import xml.etree.ElementTree as ET
from typing import Any

from .base import SqlDriver, SqlDriverError

LOGIN_PATH_NAME_RE = re.compile(r"^[A-Za-z0-9._-]+$")
XSI_NIL_ATTR = "{http://www.w3.org/2001/XMLSchema-instance}nil"


def parse_mysql_xml_rows(xml_text: str) -> list[dict[str, Any]]:
    """解析 `mysql --xml` 输出为行字典列表，精确还原 NULL 与多行字符串。"""
    stripped = (xml_text or "").strip()
    if not stripped:
        return []
    idx = stripped.find("<resultset")
    if idx == -1:
        return []
    root = ET.fromstring(stripped[idx:])
    rows: list[dict[str, Any]] = []
    for row_el in root.findall("row"):
        item: dict[str, Any] = {}
        for field_el in row_el.findall("field"):
            col_name = field_el.attrib.get("name") or ""
            if field_el.attrib.get(XSI_NIL_ATTR) == "true":
                item[col_name] = None
            else:
                val_txt = field_el.text or ""
                if re.fullmatch(r"-?(?:0|[1-9]\d*)", val_txt) and len(val_txt.lstrip("-")) < 16:
                    try:
                        item[col_name] = int(val_txt)
                    except ValueError:
                        item[col_name] = val_txt
                else:
                    item[col_name] = val_txt
        rows.append(item)
    return rows


def validate_login_path_name(name: str) -> str:
    clean = (name or "").strip()
    if not clean or not LOGIN_PATH_NAME_RE.match(clean):
        raise SqlDriverError(f"非法的 login-path 名称: {name!r}")
    return clean


class MysqlLoginPathDriver(SqlDriver):
    name = "mysql-login-path"

    def execute(
        self,
        instance_cfg: dict[str, Any],
        schema: str,
        sql: str,
        *,
        timeout_sec: int = 60,
    ) -> list[dict[str, Any]]:
        login_path = validate_login_path_name(str(instance_cfg.get("login_path") or ""))
        mysql_bin = os.environ.get("MYSQL_BIN", "mysql")
        cmd = [
            mysql_bin,
            f"--login-path={login_path}",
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
        )
        if res.returncode != 0:
            err_msg = (res.stderr or res.stdout or "").strip()
            raise SqlDriverError(f"MySQL login-path 查询失败 (rc={res.returncode}): {err_msg[:400]}")
        return parse_mysql_xml_rows(res.stdout or "")
