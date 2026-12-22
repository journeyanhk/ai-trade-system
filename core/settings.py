"""环境变量与基础运行配置加载（强制 Paper Only 及生产凭据校验）。"""

from __future__ import annotations

from pathlib import Path
from urllib.parse import urlparse

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class LiveTradingForbiddenError(RuntimeError):
    """任何试图开启实盘模式的行为都会触发此致命异常。"""


class InsecureConfigurationError(RuntimeError):
    """非开发环境使用默认或弱凭据配置。"""


_FORBIDDEN_DEFAULT_TOKENS = {
    "",
    "change_me_in_production",
    "dev_admin_token_change_me",
    "admin",
    "secret",
    "token",
}

_FORBIDDEN_DEFAULT_DB_PASSWORDS = {
    "",
    "aitrader_dev_pass",
    "postgres",
    "password",
    "123456",
}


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

    @model_validator(mode="after")
    def validate_non_dev_credentials(self) -> "AppSettings":
        env = self.app_env.strip().lower()
        if env not in {"development", "dev", "test", "testing"}:
            tok = self.admin_api_token.strip()
            if tok in _FORBIDDEN_DEFAULT_TOKENS or len(tok) < 16:
                raise InsecureConfigurationError(
                    "非开发环境禁止使用默认、空或过短(<16位)的 ADMIN_API_TOKEN"
                )
            parsed = urlparse(self.database_url)
            if parsed.scheme.startswith("postgresql"):
                pwd = (parsed.password or "").strip()
                if pwd in _FORBIDDEN_DEFAULT_DB_PASSWORDS:
                    raise InsecureConfigurationError(
                        "非开发环境禁止使用默认或空的 PostgreSQL 数据库密码"
                    )
        return self


def get_settings() -> AppSettings:
    return AppSettings()
