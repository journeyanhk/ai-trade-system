"""R2-P0-02 PostgreSQL 测试环境保护机制自动化测试。"""

from __future__ import annotations

import pytest

from tests.pg_test_guard import UnsafeTestDatabaseError, assert_safe_pg_test_target


def test_r2_p0_02_rejects_production_or_unmarked_pg_database():
    # 1. 拒绝正式库名 aitradersys
    with pytest.raises(UnsafeTestDatabaseError, match="正式或保留数据库名"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys",
            allow_cleanup="1",
        )

    # 2. 拒绝未设置 PG_TEST_ALLOW_CLEANUP=1
    with pytest.raises(UnsafeTestDatabaseError, match="PG_TEST_ALLOW_CLEANUP=1"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys_test",
            allow_cleanup="0",
        )

    # 3. 拒绝不含 _test 后缀的库名
    with pytest.raises(UnsafeTestDatabaseError, match="必须包含 '_test'"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/staging_db",
            allow_cleanup="1",
        )

    # 4. 合法隔离测试库放行
    assert (
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys_test",
            allow_cleanup="1",
        )
        == "aitradersys_test"
    )
