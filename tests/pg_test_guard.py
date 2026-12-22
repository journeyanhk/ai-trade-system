"""R2-P0-02 & R3-03 PostgreSQL 测试数据库隔离与防误清理安全保护。"""

from __future__ import annotations

import re
from urllib.parse import urlparse, urlunparse


class UnsafeTestDatabaseError(RuntimeError):
    """拒绝在非隔离、非临时或正式数据库上执行测试操作。"""


_FORBIDDEN_DB_NAMES = {"", "aitradersys", "postgres", "prod", "production", "main", "template0", "template1"}
_EPHEMERAL_DB_PATTERN = re.compile(r"^aitradersys_tmp_test_[a-f0-9]{8,16}$")


def assert_safe_pg_test_target(
    db_url: str,
    *,
    isolated_instance: str,
    require_ephemeral: bool = False,
) -> str:
    """校验 PostgreSQL 连接必须属于明确声明的独立隔离测试实例，且绝非正式库。"""
    if not db_url or not db_url.startswith("postgresql"):
        raise UnsafeTestDatabaseError(f"非 PostgreSQL 测试连接串，拒绝执行: {db_url!r}")
    if isolated_instance.strip() != "1":
        raise UnsafeTestDatabaseError(
            "未设置 PG_TEST_ISOLATED_INSTANCE=1，拒绝执行 PostgreSQL 集成测试"
        )
    parsed = urlparse(db_url)
    db_name = (parsed.path or "").lstrip("/").strip()
    if db_name.lower() in _FORBIDDEN_DB_NAMES:
        raise UnsafeTestDatabaseError(
            f"禁止对正式或保留数据库名 {db_name!r} 执行测试"
        )
    if require_ephemeral:
        if not _EPHEMERAL_DB_PATTERN.match(db_name):
            raise UnsafeTestDatabaseError(
                f"临时测试库名 {db_name!r} 必须严格匹配 aitradersys_tmp_test_<hex>"
            )
    elif "_test" not in db_name.lower() and not db_name.lower().startswith("aitradersys_ci"):
        raise UnsafeTestDatabaseError(
            f"测试数据库名 {db_name!r} 必须包含 '_test' 或以 'aitradersys_ci' 开头"
        )
    return db_name


def build_ephemeral_pg_url(base_url: str, ephemeral_db_name: str) -> str:
    """基于隔离测试实例连接串构造指向全新临时空数据库的 URL。"""
    if not _EPHEMERAL_DB_PATTERN.match(ephemeral_db_name):
        raise UnsafeTestDatabaseError(f"非法的临时测试库名: {ephemeral_db_name!r}")
    parsed = urlparse(base_url)
    return urlunparse(parsed._replace(path=f"/{ephemeral_db_name}"))
