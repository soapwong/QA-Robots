"""SQL 只读执行驱动抽象基类。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any


class SqlDriverError(RuntimeError):
    """SQL 驱动配置或执行失败。"""


class SqlDriver(ABC):
    """抽象 SQL 查询驱动：接收实例配置、库名与已校验 SQL，返回标准行字典列表。"""

    name: str = ""

    @abstractmethod
    def execute(
        self,
        instance_cfg: dict[str, Any],
        schema: str,
        sql: str,
        *,
        timeout_sec: int = 60,
    ) -> list[dict[str, Any]]:
        """执行单条只读 SQL 并返回行字典列表。"""
