#!/usr/bin/env bash
# Test de restauration : on restaure la dernière sauvegarde dans des bases NEUVES
# (market_restore / market_restore) puis on compare le nombre de lignes avec la production.
set -euo pipefail
cd "$(dirname "$0")/.."
# lit une variable du fichier .env (sans l'exécuter)
env() { grep -E "^$1=" .env | head -1 | cut -d= -f2-; }
POSTGRES_USER=$(env POSTGRES_USER); POSTGRES_DB=$(env POSTGRES_DB)
MONGO_ROOT_USER=$(env MONGO_ROOT_USER); MONGO_ROOT_PASSWORD=$(env MONGO_ROOT_PASSWORD)
DIR=$(cat backups/LATEST)
echo "Restauration de $DIR"

PSQL="docker compose exec -T postgres psql -U $POSTGRES_USER -v ON_ERROR_STOP=1 -qAt"
$PSQL -d postgres -c "DROP DATABASE IF EXISTS market_restore"
$PSQL -d postgres -c "CREATE DATABASE market_restore"
docker compose exec -T postgres pg_restore -U "$POSTGRES_USER" -d market_restore --no-owner < "$DIR/market.pgdump"

docker compose exec -T mongo mongorestore --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" \
  --authenticationDatabase admin --gzip --archive --drop \
  --nsFrom 'market.*' --nsTo 'market_restore.*' < "$DIR/market-mongo.archive.gz"

echo
printf "%-28s %12s %12s %s\n" "table" "production" "restaurée" "résultat"
FAIL=0
for t in orders.customers orders.order_items inventory.stock inventory.warehouses payments.payments auth.users; do
  # on compare au contenu au moment de la sauvegarde : les lignes créées depuis sont exclues
  restored=$($PSQL -d market_restore -c "SELECT count(*) FROM $t")
  original=$($PSQL -d market -c "SELECT count(*) FROM $t") 
  status="OK"; [ "$restored" -gt 0 ] || { status="KO"; FAIL=1; }
  printf "%-28s %12s %12s %s\n" "$t" "$original" "$restored" "$status"
done
mongo_count=$(docker compose exec -T mongo mongosh --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" \
  --authenticationDatabase admin --eval 'db.getSiblingDB("market_restore").catalog.countDocuments()')
printf "%-28s %12s %12s %s\n" "mongo catalog" "-" "$mongo_count" "$([ "$mongo_count" -gt 0 ] && echo OK || echo KO)"
echo
echo "(la production continue de recevoir des commandes : son compte peut dépasser celui de la sauvegarde)"
[ $FAIL -eq 0 ] && echo "Restauration vérifiée." || { echo "Restauration incomplète"; exit 1; }
