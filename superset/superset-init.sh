#!/usr/bin/env bash
set -e

echo "Upgrading database..."
superset db upgrade

echo "Creating Admin user (if not exists)..."
superset fab create-admin \
  --username "${ADMIN_USERNAME:-admin}" \
  --firstname Superset \
  --lastname Admin \
  --email "${ADMIN_EMAIL:-admin@superset.com}" \
  --password "${ADMIN_PASSWORD:-admin}" \
  || true

echo "Initializing roles and permissions..."
superset init

echo "Starting Superset server..."
exec /usr/bin/run-server.sh
