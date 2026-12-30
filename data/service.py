"""P1-01 / TD-P2-01 正式运行数据服务初始化接线（基于数据库 ACTIVE 配置快照）。"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from core.bootstrap import BootstrapPhase, bootstrap_system
from core.config_service import ConfigService
from core.database import DatabaseManager
from core.readiness import OperationalReadinessService
from core.security import ActorRole, DataZone, SecurityViolationError
from core.settings import AppSettings
from data.collectors.base import initialize_trusted_data_store
from data.storage.duckdb_store import DuckDBParquetStore, PITQueryMode


class DataServiceUnavailableError(RuntimeError):
    """系统未就绪或处于 RECOVERY_REQUIRED 时，拒绝提供正式可用数据服务。"""


class PlatformDataService:
    """正式运行期受控数据服务：持有冻结的 DuckDBParquetStore 与只读研究接口。"""

    def __init__(
        self,
        store: DuckDBParquetStore,
        *,
        config_version_id: str,
        dataset_service: Any | None = None,
    ) -> None:
        self._store = store
        self.config_version_id = config_version_id
        self._dataset_service = dataset_service

    @classmethod
    def initialize_from_runtime(
        cls,
        settings: AppSettings,
        *,
        actor_role: ActorRole,
        dataset_service: Any | None = None,
    ) -> "PlatformDataService":
        """正式启动/重启路径：仅从数据库 ACTIVE 配置加载并冻结数据区域注册表。"""
        if actor_role not in {ActorRole.SYSTEM_CORE, ActorRole.HUMAN_ADMIN}:
            raise SecurityViolationError(
                f"角色 {actor_role.value} 无权初始化正式数据服务"
            )

        boot_res, db_mgr, duck_store = bootstrap_system(settings)
        if not boot_res.db_healthy or boot_res.status == "RECOVERY_REQUIRED" or boot_res.active_config is None:
            raise DataServiceUnavailableError(
                f"系统处于 {boot_res.status} ({boot_res.bootstrap_phase.value})，拒绝生成可用数据资源: {boot_res.degraded_reason}"
            )

        report = OperationalReadinessService.evaluate(
            settings=settings, db_mgr=db_mgr, duck_store=duck_store
        )
        if not report.infrastructure_ready:
            raise DataServiceUnavailableError(
                f"基础设施未就绪，拒绝生成可用数据资源: {report.degraded_reasons}"
            )

        with db_mgr.session() as db:
            snap = ConfigService.get_active_snapshot(db)
            if snap is None:
                raise DataServiceUnavailableError("缺少 ACTIVE 配置快照")
            active_bundle = ConfigService.parse_snapshot_bundle(snap)
            cfg_ver_id = snap.config_version_id

        initialize_trusted_data_store(
            duck_store,
            config=active_bundle,
            actor_role=actor_role,
            freeze=True,
        )
        return cls(duck_store, config_version_id=cfg_ver_id, dataset_service=dataset_service)

    def query_point_in_time(
        self,
        *,
        exchange: str,
        market_type: str,
        symbol: str,
        data_type: str,
        timeframe: str,
        decision_time: datetime,
        actor_role: ActorRole,
        data_zone: DataZone | None = None,
        query_mode: PITQueryMode = PITQueryMode.OBSERVED_AS_OF,
        research_as_of: datetime | None = None,
        data_cutoff: datetime | None = None,
    ) -> list[dict[str, Any]]:
        return self._store.query_point_in_time(
            exchange=exchange,
            market_type=market_type,
            symbol=symbol,
            data_type=data_type,
            timeframe=timeframe,
            decision_time=decision_time,
            actor_role=actor_role,
            data_zone=data_zone,
            query_mode=query_mode,
            research_as_of=research_as_of,
            data_cutoff=data_cutoff,
        )

    def get_research_view(self) -> "ReadOnlyResearchDataView":
        """向研究任务暴露最小受控只读 PIT 视图，不暴露底层存储与未完成行情。"""
        return ReadOnlyResearchDataView(self)

    def create_dataset_research_view(
        self,
        *,
        actor_identity: str,
        actor_role: ActorRole,
    ) -> Any:
        """R4 P0-A: 仅允许非封存普通研究角色获取固定身份只读视图，禁止自选高权限角色或注入服务。"""
        from core.security import SecurityViolationError
        from data.datasets.service import ReadOnlyResearchDataView as DatasetReadOnlyView

        _ORDINARY_RESEARCH_ROLES = frozenset(
            {
                ActorRole.HUNTER_AGENT,
                ActorRole.STRATEGIST_AGENT,
                ActorRole.ANALYST_AGENT,
                ActorRole.VERIFIER_AGENT,
            }
        )
        if self._dataset_service is None:
            raise DataServiceUnavailableError("PlatformDataService 未绑定受信任 dataset_service，拒绝创建研究视图")
        if actor_role not in _ORDINARY_RESEARCH_ROLES:
            raise SecurityViolationError(
                f"DSV-R2-01: 普通研究视图工厂禁止调用方声明高权限角色 {actor_role.value}"
            )
        return DatasetReadOnlyView(
            dataset_service=self._dataset_service,
            actor_identity=actor_identity,
            actor_role=actor_role,
        )


class ReadOnlyResearchDataView:
    """普通研究任务持有的受控只读数据视图。"""

    def __init__(self, service: PlatformDataService) -> None:
        self._service = service

    def query_point_in_time(self, **kwargs: Any) -> list[dict[str, Any]]:
        return self._service.query_point_in_time(**kwargs)
