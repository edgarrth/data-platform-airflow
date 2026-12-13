#!/usr/bin/env bash
set -Eeuo pipefail
install -m 0400 -o mongodb -g mongodb /run/secrets/mongo_key /run/mongo/key
install -m 0400 -o mongodb -g mongodb /run/secrets/mongo_admin /run/mongo/admin
export MONGO_INITDB_ROOT_PASSWORD_FILE=/run/mongo/admin
chown mongodb:mongodb /run/mongo
exec /usr/local/bin/docker-entrypoint.sh mongod --replSet rs0 --keyFile /run/mongo/key \
  --bind_ip_all --auth --oplogSize 512 --wiredTigerCacheSizeGB 0.25
