#!/usr/bin/env bash
set -euo pipefail

# 可配置安全恢复脚本：校验 SHA-256/gzip、非空目标保护、ON_ERROR_STOP=1 及恢复后状态核对
BACKUP_FILE=""
FORCE_OVERWRITE="false"
TARGET_MODE="${RESTORE_MODE:-auto}" # auto | pg_url | pg_container | sqlite

while [[ $# -gt 0 ]]; do
  case "$1" in
    --force) FORCE_OVERWRITE="true"; shift ;;
    *) BACKUP_FILE="$1"; shift ;;
  esac
done

if [[ -z "$BACKUP_FILE" || ! -f "$BACKUP_FILE" ]]; then
  echo "[ERROR] 用法: $0 <backup_file.gz> [--force]" >&2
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

if [[ "$TARGET_MODE" == "sqlite" ]] || { [[ "$TARGET_MODE" == "auto" ]] && [[ -n "${SQLITE_DB_PATH:-}" ]]; }; then
  DB_PATH="${SQLITE_DB_PATH:?SQLITE_DB_PATH must be set}"
  if [[ -f "$DB_PATH" && "$FORCE_OVERWRITE" != "true" ]]; then
    echo "[ERROR] 非空目标保护：目标 SQLite 库已存在 ($DB_PATH)，必须显式传入 --force" >&2
    exit 5
  fi
  mkdir -p "$(dirname "$DB_PATH")"
  gunzip -c "$BACKUP_FILE" > "${DB_PATH}.tmp"
  mv "${DB_PATH}.tmp" "$DB_PATH"
  # 恢复后业务状态核对
  ACC_CNT="$(python3 -c "import sqlite3, sys; c=sqlite3.connect(sys.argv[1]); print(c.execute('SELECT COUNT(*) FROM paper_accounts').fetchone()[0])" "$DB_PATH")"
  echo "RESTORE_OK:sqlite:accounts=${ACC_CNT}"
elif [[ "$TARGET_MODE" == "pg_url" ]] || { [[ "$TARGET_MODE" == "auto" ]] && [[ -n "${PG_DATABASE_URL:-}" ]]; }; then
  EXISTING_TABLES="$(psql "${PG_DATABASE_URL}" -tAc "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public';" | tr -d '[:space:]')"
  if [[ "${EXISTING_TABLES:-0}" -gt 0 && "$FORCE_OVERWRITE" != "true" ]]; then
    echo "[ERROR] 非空目标保护：目标 PostgreSQL 库已有 ${EXISTING_TABLES} 张表，必须显式传入 --force" >&2
    exit 5
  fi
  gunzip -c "$BACKUP_FILE" | psql "${PG_DATABASE_URL}" -v ON_ERROR_STOP=1 >/dev/null
  ACC_CNT="$(psql "${PG_DATABASE_URL}" -tAc "SELECT COUNT(*) FROM paper_accounts;" | tr -d '[:space:]')"
  echo "RESTORE_OK:pg_url:accounts=${ACC_CNT}"
else
  CONTAINER="${PG_CONTAINER:-}"
  if [[ -z "$CONTAINER" ]]; then
    CONTAINER="$(docker ps --format '{{.Names}}' | grep -E 'postgres' | head -n 1 || true)"
  fi
  if [[ -z "$CONTAINER" ]]; then
    echo "[ERROR] 未找到 PostgreSQL 容器，且未设置 PG_DATABASE_URL 或 SQLITE_DB_PATH" >&2
    exit 3
  fi
  EXISTING_TABLES="$(docker exec "$CONTAINER" psql -U "${POSTGRES_USER:-aitrader}" -d "${POSTGRES_DB:-aitradersys}" -tAc "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='public';")"
  if [[ "${EXISTING_TABLES:-0}" -gt 0 && "$FORCE_OVERWRITE" != "true" ]]; then
    echo "[ERROR] 非空目标保护：目标容器数据库已有 ${EXISTING_TABLES} 张表，必须显式传入 --force" >&2
    exit 5
  fi
  gunzip -c "$BACKUP_FILE" | docker exec -i "$CONTAINER" psql -U "${POSTGRES_USER:-aitrader}" -d "${POSTGRES_DB:-aitradersys}" -v ON_ERROR_STOP=1 >/dev/null
  ACC_CNT="$(docker exec "$CONTAINER" psql -U "${POSTGRES_USER:-aitrader}" -d "${POSTGRES_DB:-aitradersys}" -tAc "SELECT COUNT(*) FROM paper_accounts;")"
  echo "RESTORE_OK:pg_container:accounts=${ACC_CNT}"
fi
