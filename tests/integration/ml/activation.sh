#!/usr/bin/env bash
set -euo pipefail
image=$(awk '/image: postgres:16-alpine@sha256:/{print $2;exit}' infrastructure/compose.yaml)
docker run --rm -i --user postgres --network none --memory 256m \
  --tmpfs /var/lib/postgresql/data:rw,size=100m,uid=70,gid=70 \
  -v "$PWD/infrastructure/init/migrations/platform_control:/ddl:ro" \
  --entrypoint sh "$image" -ec '
    initdb --auth-local=trust --auth-host=reject -D "$PGDATA" >/dev/null
    pg_ctl -D "$PGDATA" -o "-h \"\" -c shared_buffers=16MB" -l /tmp/postgres.log -w start
    psql -X -q -v ON_ERROR_STOP=1 -d postgres
  ' <tests/integration/ml/activation.sql
