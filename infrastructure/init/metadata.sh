#!/bin/sh
set -eu
DB_USER_PASSWORD=$(cat /run/secrets/om_db)
FERNET_KEY=$(cat /run/secrets/om_fernet)
export DB_USER_PASSWORD FERNET_KEY
case "$1" in
  migrate)
    /bin/bash ./bootstrap/openmetadata-ops.sh migrate
    if [ -r /run/secrets/om_admin ]; then
        report=$(mktemp)
        trap 'rm -f "$report"' EXIT
        if ! /bin/bash ./bootstrap/openmetadata-ops.sh create-user -u edep@openmetadata.org --admin -p < /run/secrets/om_admin > "$report" 2>&1; then
            grep -Fxq 'User edep@openmetadata.org already exists.' "$report" || exit 1
        fi
        echo 'Identidad local de OpenMetadata inicializada'
    fi
    ;;
  server) exec /bin/bash /openmetadata-start.sh ;;
  *) exit 64 ;;
esac
