"""R2-P0-02 PostgreSQL 测试数据库隔离与防误清理安全保护。"""

from __future__ import annotations

from urllib.parse import urlparse


class UnsafeTestDatabaseError(RuntimeError):
    """拒绝在非隔离或正式数据库上执行破坏性测试清理。"""


_FORBIDDEN_DB_NAMES = {"", "aitradersys", "postgres", "prod", "production", "main"}


def assert_safe_pg_test_target(db_url: str, *, allow_cleanup: str) -> str:
    """校验目标 PostgreSQL URL 必须属于明确允许清理的隔离测试库。"""
    if not db_url or not db_url.startswith("postgresql"):
        raise UnsafeTestDatabaseError(f"非 PostgreSQL 测试连接串，拒绝清理: {db_url!r}")
    if allow_cleanup.strip() != "1":
        raise UnsafeTestDatabaseError(
            "未设置 PG_TEST_ALLOW_CLEANUP=1，禁止对目标数据库执行清理操作"
        )
    parsed = urlparse(db_url)
    db_name = (parsed.path or "").lstrip("/").strip()
    if db_name.lower() in _FORBIDDEN_DB_NAMES:
        raise UnsafeTestDatabaseError(
            f"禁止对正式或保留数据库名 {db_name!r} 执行测试清理"
        )
    if "_test" not in db_name.lower() and not db_name.lower().startswith("aitradersys_ci"):
        raise UnsafeTestDatabaseError(
            f"测试数据库名 {db_name!r} 必须包含 '_test' 或以 'aitradersys_ci' 开头"
        )
    return db_name
