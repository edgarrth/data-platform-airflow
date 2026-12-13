#!/usr/bin/env bash
set -Eeuo pipefail
export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_REGION=us-east-1
AWS_ACCESS_KEY_ID="$(< /run/secrets/flink_access)"
AWS_SECRET_ACCESS_KEY="$(< /run/secrets/flink_secret)"
AWS_SESSION_TOKEN="$(< /run/secrets/flink_token)"
export JAVA_TOOL_OPTIONS="--add-opens=java.base/java.io=ALL-UNNAMED -Djava.security.auth.login.config=/run/secrets/flink_jaas"
exec /docker-entrypoint.sh "$@"
