#!/usr/bin/env bash
set -euo pipefail

# 强制显式指定备份模式（禁止自动搜索/选择不确定的 PostgreSQL 容器）
BACKUP_DIR="${1:-./backups}"
TARGET_MODE="${BACKUP_MODE:-}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$BACKUP_DIR"

if [[ -z "$TARGET_MODE" ]]; then
  echo "[ERROR] 必须显式指定 BACKUP_MODE (sqlite | pg_url | pg_container)" >&2
  exit 1
fi

OUT_FILE=""

case "$TARGET_MODE" in
  sqlite)
    if [[ -z "${SQLITE_DB_PATH:-}" ]]; then
      echo "[ERROR] sqlite 模式必须显式提供 SQLITE_DB_PATH" >&2
      exit 2
    fi
    if [[ ! -f "$SQLITE_DB_PATH" ]]; then
      echo "[ERROR] SQLite 数据库文件不存在: $SQLITE_DB_PATH" >&2
      exit 2
    fi
    OUT_FILE="${BACKUP_DIR}/aitradersys_sqlite_${TIMESTAMP}.db.gz"
    python3 -c "import sqlite3, sys; src=sqlite3.connect(sys.argv[1]); dst=sqlite3.connect(sys.argv[2]); src.backup(dst); dst.close(); src.close()" "$SQLITE_DB_PATH" "${OUT_FILE%.gz}"
    gzip -f "${OUT_FILE%.gz}"
    ;;
  pg_url)
    if [[ -z "${PG_DATABASE_URL:-}" ]]; then
      echo "[ERROR] pg_url 模式必须显式提供 PG_DATABASE_URL" >&2
      exit 2
    fi
    OUT_FILE="${BACKUP_DIR}/aitradersys_pg_${TIMESTAMP}.sql.gz"
    pg_dump --no-owner --no-acl "${PG_DATABASE_URL}" | gzip > "$OUT_FILE"
    ;;
  pg_container)
    if [[ -z "${PG_CONTAINER:-}" || -z "${POSTGRES_DB:-}" || -z "${POSTGRES_USER:-}" ]]; then
      echo "[ERROR] pg_container 模式必须同时显式提供 PG_CONTAINER, POSTGRES_DB, POSTGRES_USER" >&2
      exit 2
    fi
    OUT_FILE="${BACKUP_DIR}/aitradersys_pg_${TIMESTAMP}.sql.gz"
    docker exec "$PG_CONTAINER" pg_dump --no-owner --no-acl -U "$POSTGRES_USER" -d "$POSTGRES_DB" | gzip > "$OUT_FILE"
    ;;
  *)
    echo "[ERROR] 不支持的 BACKUP_MODE: ${TARGET_MODE}（仅允许 sqlite | pg_url | pg_container）" >&2
    exit 1
    ;;
esac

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
