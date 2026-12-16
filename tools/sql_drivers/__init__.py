"""可插拔 SQL 只读执行驱动注册表与实例规范解析器。"""

from __future__ import annotations

from typing import Any

from .base import SqlDriver, SqlDriverError
from .command import CommandSqlDriver
from .mysql_dsn import MysqlDsnDriver
from .mysql_login_path import MysqlLoginPathDriver

LOGIN_PATH_PREFIX = "login-path:"

_DRIVERS: dict[str, SqlDriver] = {
    MysqlLoginPathDriver.name: MysqlLoginPathDriver(),
    MysqlDsnDriver.name: MysqlDsnDriver(),
    CommandSqlDriver.name: CommandSqlDriver(),
}


def register_sql_driver(driver: SqlDriver) -> None:
    _DRIVERS[driver.name] = driver


def get_sql_driver(driver_name: str) -> SqlDriver:
    key = (driver_name or "").strip().lower()
    if key not in _DRIVERS:
        raise SqlDriverError(f"未知的 SQL 驱动 `{driver_name}`，可用驱动：{', '.join(sorted(_DRIVERS))}")
    return _DRIVERS[key]


def resolve_instance_spec(raw_instance: Any) -> tuple[str, dict[str, Any]]:
    """把配置中的实例定义标准化为 `(driver_name, instance_cfg)`。"""
    if isinstance(raw_instance, dict):
        driver_name = str(raw_instance.get("driver") or "").strip().lower()
        if not driver_name:
            raise SqlDriverError("sql_instances 字典项缺少 `driver` 字段")
        return driver_name, dict(raw_instance)
    if isinstance(raw_instance, str):
        clean = raw_instance.strip()
        if not clean:
            raise SqlDriverError("实例配置不能为空")
        if clean.startswith(LOGIN_PATH_PREFIX):
            return MysqlLoginPathDriver.name, {"driver": MysqlLoginPathDriver.name, "login_path": clean[len(LOGIN_PATH_PREFIX):].strip()}
        raise SqlDriverError(
            f"字符串形式实例 `{clean}` 必须使用 `login-path:<name>`，或改用对象形式 `{{\"driver\": \"command\", ...}}`"
        )
    raise SqlDriverError(f"不支持的实例配置类型: {type(raw_instance).__name__}")


def execute_readonly_sql(
    raw_instance: Any,
    schema: str,
    sql: str,
    *,
    timeout_sec: int = 60,
) -> list[dict[str, Any]]:
    driver_name, cfg = resolve_instance_spec(raw_instance)
    driver = get_sql_driver(driver_name)
    return driver.execute(cfg, schema, sql, timeout_sec=timeout_sec)


__all__ = [
    "LOGIN_PATH_PREFIX",
    "SqlDriver",
    "SqlDriverError",
    "CommandSqlDriver",
    "MysqlDsnDriver",
    "MysqlLoginPathDriver",
    "execute_readonly_sql",
    "get_sql_driver",
    "register_sql_driver",
    "resolve_instance_spec",
]
