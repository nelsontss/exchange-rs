#!/usr/bin/env bash
# Dump the exchange PostgreSQL database and optionally upload the archive to R2.
#
# Usage:
#   scripts/backup-prod.sh
#   ENV_FILE=/path/to/.env.prod scripts/backup-prod.sh
#
# Requires the production stack to be running and the `aws` CLI for uploads.
set -euo pipefail
umask 077

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env.prod}"
COMPOSE_FILE="${COMPOSE_FILE:-$ROOT_DIR/compose.prod.yaml}"
BACKUP_DIR="${BACKUP_DIR:-$ROOT_DIR/backups}"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "missing env file: $ENV_FILE" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

mkdir -p "$BACKUP_DIR"
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
filename="postgres-$timestamp.sql.gz"
file="$BACKUP_DIR/$filename"

docker compose -f "$COMPOSE_FILE" --env-file "$ENV_FILE" exec -T postgres \
  pg_dump --clean --if-exists -U "$POSTGRES_USER" -d "$POSTGRES_DB" | gzip -9 > "$file"
echo "wrote $file"

if [[ -n "${BACKUP_S3_URL:-}" ]]; then
  if command -v aws >/dev/null 2>&1; then
    AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" \
    AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY" \
    AWS_DEFAULT_REGION="${R2_REGION:-auto}" \
      aws --endpoint-url "$R2_ENDPOINT_URL" s3 cp "$file" "${BACKUP_S3_URL%/}/$filename"
    echo "uploaded to ${BACKUP_S3_URL%/}/$filename"
  else
    echo "aws CLI not found; kept local backup only" >&2
  fi
fi

# Keep two weeks of local archives; configure an R2 lifecycle rule for remote ones.
find "$BACKUP_DIR" -maxdepth 1 -name 'postgres-*.sql.gz' -mtime +14 -delete
