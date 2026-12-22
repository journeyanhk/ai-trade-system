#!/usr/bin/env bash
set -euo pipefail

# 可配置备份脚本：支持 PostgreSQL (PG_URL / PG_CONTAINER) 与隔离 SQLite 文件
BACKUP_DIR="${1:-./backups}"
TARGET_MODE="${BACKUP_MODE:-auto}" # auto | pg_url | pg_container | sqlite
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$BACKUP_DIR"

OUT_FILE=""

if [[ "$TARGET_MODE" == "sqlite" ]] || { [[ "$TARGET_MODE" == "auto" ]] && [[ -n "${SQLITE_DB_PATH:-}" ]]; }; then
  DB_PATH="${SQLITE_DB_PATH:?SQLITE_DB_PATH must be set}"
  if [[ ! -f "$DB_PATH" ]]; then
    echo "[ERROR] SQLite 数据库文件不存在: $DB_PATH" >&2
    exit 2
  fi
  OUT_FILE="${BACKUP_DIR}/aitradersys_sqlite_${TIMESTAMP}.db.gz"
  python3 -c "import sqlite3, gzip, shutil, sys; src=sqlite3.connect(sys.argv[1]); dst=sqlite3.connect(sys.argv[2]); src.backup(dst); dst.close(); src.close()" "$DB_PATH" "${OUT_FILE%.gz}"
  gzip -f "${OUT_FILE%.gz}"
elif [[ "$TARGET_MODE" == "pg_url" ]] || { [[ "$TARGET_MODE" == "auto" ]] && [[ -n "${PG_DATABASE_URL:-}" ]]; }; then
  OUT_FILE="${BACKUP_DIR}/aitradersys_pg_${TIMESTAMP}.sql.gz"
  pg_dump --no-owner --no-acl "${PG_DATABASE_URL}" | gzip > "$OUT_FILE"
else
  CONTAINER="${PG_CONTAINER:-}"
  if [[ -z "$CONTAINER" ]]; then
    CONTAINER="$(docker ps --format '{{.Names}}' | grep -E 'postgres' | head -n 1 || true)"
  fi
  if [[ -z "$CONTAINER" ]]; then
    echo "[ERROR] 未找到 PostgreSQL 容器，且未设置 PG_DATABASE_URL 或 SQLITE_DB_PATH" >&2
    exit 3
  fi
  OUT_FILE="${BACKUP_DIR}/aitradersys_pg_${TIMESTAMP}.sql.gz"
  docker exec "$CONTAINER" pg_dump -U "${POSTGRES_USER:-aitrader}" -d "${POSTGRES_DB:-aitradersys}" | gzip > "$OUT_FILE"
fi

# 完整性校验：压缩包可读、非空、生成 SHA-256 校验和
if [[ ! -s "$OUT_FILE" ]]; then
  echo "[ERROR] 备份文件为空: $OUT_FILE" >&2
  exit 4
fi
gzip -t "$OUT_FILE"
if command -v sha256sum >/dev/null 2>&1; then
  sha256sum "$OUT_FILE" > "${OUT_FILE}.sha256"
else
  shasum -a 256 "$OUT_FILE" > "${OUT_FILE}.sha256"
fi
echo "BACKUP_OK:$OUT_FILE"
