#!/usr/bin/env bash
set -euo pipefail

BACKUP_DIR="${1:-./backups}"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$BACKUP_DIR"

if docker ps --format '{{.Names}}' | grep -q '^aitrader_postgres$'; then
  OUT_FILE="${BACKUP_DIR}/aitradersys_${TIMESTAMP}.sql.gz"
  docker exec aitrader_postgres pg_dump -U aitrader -d aitradersys | gzip > "$OUT_FILE"
  echo "PostgreSQL 备份完成: $OUT_FILE"
else
  echo "未检测到运行中的 aitrader_postgres 容器；若为本地 SQLite 测试库，请直接备份 ./data/storage/aitrader_local.db"
  exit 1
fi
