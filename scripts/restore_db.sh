#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "用法: $0 <backup_file.sql.gz>"
  exit 1
fi

BACKUP_FILE="$1"
if [[ ! -f "$BACKUP_FILE" ]]; then
  echo "备份文件不存在: $BACKUP_FILE"
  exit 1
fi

gunzip -c "$BACKUP_FILE" | docker exec -i aitrader_postgres psql -U aitrader -d aitradersys
echo "PostgreSQL 恢复完成: $BACKUP_FILE"
