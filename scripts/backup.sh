#!/usr/bin/env bash
# Sauvegarde PostgreSQL (format custom, compressé) + MongoDB (archive gzip) dans ./backups/<date>/
set -euo pipefail
cd "$(dirname "$0")/.."
# lit une variable du fichier .env (sans l'exécuter)
env() { grep -E "^$1=" .env | head -1 | cut -d= -f2-; }
POSTGRES_USER=$(env POSTGRES_USER); POSTGRES_DB=$(env POSTGRES_DB)
MONGO_ROOT_USER=$(env MONGO_ROOT_USER); MONGO_ROOT_PASSWORD=$(env MONGO_ROOT_PASSWORD)
STAMP=$(date +%Y%m%d-%H%M%S)
DIR="backups/$STAMP"
mkdir -p "$DIR"

echo "-> PostgreSQL (pg_dump -Fc)"
docker compose exec -T postgres pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc > "$DIR/market.pgdump"

echo "-> MongoDB (mongodump --gzip --archive)"
docker compose exec -T mongo mongodump --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" \
  --authenticationDatabase admin --db market --gzip --archive > "$DIR/market-mongo.archive.gz"

ls -lh "$DIR"
echo "$DIR" > backups/LATEST
echo "Sauvegarde terminée : $DIR"
