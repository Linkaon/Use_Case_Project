#!/bin/bash
# Crée un rôle PostgreSQL par service. Les mots de passe viennent du fichier .env
# (variables passées au conteneur), jamais du dépôt.
set -euo pipefail

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
CREATE ROLE orders_svc    LOGIN PASSWORD '${ORDERS_DB_PASSWORD}';
CREATE ROLE inventory_svc LOGIN PASSWORD '${INVENTORY_DB_PASSWORD}';
CREATE ROLE payments_svc  LOGIN PASSWORD '${PAYMENTS_DB_PASSWORD}';
CREATE ROLE auth_svc      LOGIN PASSWORD '${AUTH_DB_PASSWORD}';
CREATE ROLE analytics_svc LOGIN PASSWORD '${ANALYTICS_DB_PASSWORD}';
CREATE ROLE lake_reader   LOGIN PASSWORD '${LAKE_READER_DB_PASSWORD}';
EOSQL
