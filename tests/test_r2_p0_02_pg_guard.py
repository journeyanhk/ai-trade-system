"""R2-P0-02 & R3-03 PostgreSQL 测试环境隔离与 CI 失败保护自动化测试。"""

from __future__ import annotations

import pytest

from tests.pg_test_guard import (
    UnsafeTestDatabaseError,
    assert_safe_pg_test_target,
    build_ephemeral_pg_url,
)


def test_r2_p0_02_and_r3_03_rejects_unsafe_pg_targets():
    # 1. 拒绝正式库名 aitradersys
    with pytest.raises(UnsafeTestDatabaseError, match="正式或保留数据库名"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys",
            isolated_instance="1",
        )

    # 2. 拒绝未声明独立隔离实例 PG_TEST_ISOLATED_INSTANCE=1
    with pytest.raises(UnsafeTestDatabaseError, match="PG_TEST_ISOLATED_INSTANCE=1"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys_test",
            isolated_instance="0",
        )

    # 3. 拒绝非 PostgreSQL 连接
    with pytest.raises(UnsafeTestDatabaseError, match="非 PostgreSQL"):
        assert_safe_pg_test_target(
            "sqlite+pysqlite:///tmp/test.db",
            isolated_instance="1",
        )

    # 4. 要求临时库名时拒绝普通库名
    with pytest.raises(UnsafeTestDatabaseError, match="aitradersys_tmp_test_"):
        assert_safe_pg_test_target(
            "postgresql+psycopg://u:p@localhost:5432/aitradersys_test",
            isolated_instance="1",
            require_ephemeral=True,
        )

    # 5. 合法临时测试库放行
    eph_url = build_ephemeral_pg_url(
        "postgresql+psycopg://u:p@localhost:5432/aitradersys_test",
        "aitradersys_tmp_test_a1b2c3d4",
    )
    assert (
        assert_safe_pg_test_target(
            eph_url,
            isolated_instance="1",
            require_ephemeral=True,
        )
        == "aitradersys_tmp_test_a1b2c3d4"
    )
