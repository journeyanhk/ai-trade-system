"""环境变量与基础运行配置加载（强制 Paper Only）。"""

from __future__ import annotations

from pathlib import Path
from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class LiveTradingForbiddenError(RuntimeError):
    """任何试图开启实盘模式的行为都会触发此致命异常。"""


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="development")
    trading_mode: str = Field(default="paper")
    app_timezone: str = Field(default="Asia/Shanghai")

    database_url: str = Field(
        default="sqlite+pysqlite:///./data/storage/aitrader_local.db"
    )
    duckdb_path: Path = Field(default=Path("./data/storage/aitrader.duckdb"))
    parquet_root: Path = Field(default=Path("./data/parquet"))
    log_dir: Path = Field(default=Path("./logs"))
    config_dir: Path = Field(default=Path("./config"))

    admin_username: str = Field(default="admin")
    admin_api_token: str = Field(default="dev_admin_token_change_me")
    log_level: str = Field(default="INFO")

    @field_validator("trading_mode")
    @classmethod
    def enforce_paper_only(cls, v: str) -> str:
        normalized = v.strip().lower()
        if normalized != "paper":
            raise LiveTradingForbiddenError(
                f"系统强制仅允许 PAPER 模拟交易模式，拒绝启动 TRADING_MODE={v!r}"
            )
        return normalized


def get_settings() -> AppSettings:
    return AppSettings()
