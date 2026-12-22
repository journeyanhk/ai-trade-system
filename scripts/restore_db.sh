#!/usr/bin/env bash
set -euo pipefail

# 强制显式指定恢复模式（禁止自动搜索/选择不确定的 PostgreSQL 容器）
BACKUP_FILE=""
FORCE_OVERWRITE="false"
TARGET_MODE="${RESTORE_MODE:-}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force) FORCE_OVERWRITE="true"; shift ;;
    -*)
      echo "[ERROR] 不支持的参数: $1" >&2
      exit 1
      ;;
    *) BACKUP_FILE="$1"; shift ;;
  esac
done

if [[ -z "$TARGET_MODE" ]]; then
  echo "[ERROR] 必须显式指定 RESTORE_MODE (sqlite | pg_url | pg_container)" >&2
  exit 1
fi

if [[ -z "$BACKUP_FILE" || ! -f "$BACKUP_FILE" ]]; then
  echo "[ERROR] 用法: RESTORE_MODE=<mode> $0 <backup_file.gz> [--force]" >&2
  exit 1
fi

# 1. 备份完整性校验
if [[ -f "${BACKUP_FILE}.sha256" ]]; then
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c "${BACKUP_FILE}.sha256" >/dev/null
  else
    shasum -a 256 -c "${BACKUP_FILE}.sha256" >/dev/null
  fi
fi
gzip -t "$BACKUP_FILE"

case "$TARGET_MODE" in
  sqlite)
    if [[ -z "${SQLITE_DB_PATH:-}" ]]; then
      echo "[ERROR] sqlite 模式必须显式提供 SQLITE_DB_PATH" >&2
      exit 2
    fi
    if [[ -f "$SQLITE_DB_PATH" && "$FORCE_OVERWRITE" != "true" ]]; then
      echo "[ERROR] 非空目标保护：目标 SQLite 库已存在，必须显式传入 --force" >&2
      exit 5
    fi
    mkdir -p "$(dirname "$SQLITE_DB_PATH")"
    gunzip -c "$BACKUP_FILE" > "${SQLITE_DB_PATH}.tmp"
    mv "${SQLITE_DB_PATH}.tmp" "$SQLITE_DB_PATH"
    ACC_CNT="$(python3 -c "import sqlite3, sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT COUNT(*) FROM paper_accounts').fetchone()[0])" "$SQLITE_DB_PATH")"
    echo "RESTORE_OK:sqlite:accounts=${ACC_CNT}"
    ;;
  pg_url)
    if [[ -z "${PG_DATABASE_URL:-}" ]]; then
      echo "[ERROR] pg_url 模式必须显式提供 PG_DATABASE_URL" >&2
      exit 2
    fi
    EXISTING_TABLES="$(psql "${PG_DATABASE_URL}" -tAc "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public';" | tr -d '[:space:]')"
    if [[ "${EXISTING_TABLES:-0}" -gt 0 && "$FORCE_OVERWRITE" != "true" ]]; then
      echo "[ERROR] 非空目标保护：目标 PostgreSQL 库已有 ${EXISTING_TABLES} 张表，必须显式传入 --force" >&2
      exit 5
    fi
    gunzip -c "$BACKUP_FILE" | psql "${PG_DATABASE_URL}" -v ON_ERROR_STOP=1 >/dev/null
    ACC_CNT="$(psql "${PG_DATABASE_URL}" -tAc "SELECT COUNT(*) FROM paper_accounts;" | tr -d '[:space:]')"
    echo "RESTORE_OK:pg_url:accounts=${ACC_CNT}"
    ;;
  pg_container)
    if [[ -z "${PG_CONTAINER:-}" || -z "${POSTGRES_DB:-}" || -z "${POSTGRES_USER:-}" ]]; then
      echo "[ERROR] pg_container 模式必须同时显式提供 PG_CONTAINER, POSTGRES_DB, POSTGRES_USER" >&2
      exit 2
    fi
    EXISTING_TABLES="$(docker exec "$PG_CONTAINER" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public';" | tr -d '[:space:]')"
    if [[ "${EXISTING_TABLES:-0}" -gt 0 && "$FORCE_OVERWRITE" != "true" ]]; then
      echo "[ERROR] 非空目标保护：目标容器数据库已有 ${EXISTING_TABLES} 张表，必须显式传入 --force" >&2
      exit 5
    fi
    gunzip -c "$BACKUP_FILE" | docker exec -i "$PG_CONTAINER" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 >/dev/null
    ACC_CNT="$(docker exec "$PG_CONTAINER" psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT COUNT(*) FROM paper_accounts;" | tr -d '[:space:]')"
    echo "RESTORE_OK:pg_container:accounts=${ACC_CNT}"
    ;;
  *)
    echo "[ERROR] 不支持的 RESTORE_MODE: ${TARGET_MODE}（仅允许 sqlite | pg_url | pg_container）" >&2
    exit 1
    ;;
esac
