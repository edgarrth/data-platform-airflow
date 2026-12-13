"""Sonda de montaje desde el UID efectivo de cada contenedor del ensayo."""

import json
import os
import sys
from pathlib import Path
from uuid import UUID

from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable

ROOT = Path("/run/secrets/crypto")


def initialize(request):
    import psycopg

    from infrastructure.init.crypto import provision
    from infrastructure.init.migrate import migrate

    params = dict(
        host="postgres-platform",
        user="platform_init",
        password=Path("/run/secrets/initializer").read_text(),
        autocommit=True,
        connect_timeout=5,
    )
    with (
        psycopg.connect(dbname="platform_control", **params) as control,
        psycopg.connect(dbname="warehouse", **params) as warehouse,
    ):
        for conn in (control, warehouse):
            migrate(conn)
        state = provision(
            control, warehouse, UUID(request["project"]), ROOT, rotate_to=request.get("rotate_to")
        )
    return state.active


def read(request):
    purposes = {"field"} if request["role"] == "source-api" else {"field", "raw"}
    if set(os.listdir(ROOT)) != purposes:
        raise PermissionError("Montajes de keysets incorrectos")
    mounts = {purpose: ROOT / purpose for purpose in purposes}
    if not all(os.statvfs(p).f_flag & os.ST_RDONLY for p in mounts.values()):
        raise PermissionError("Se requiere montaje de sólo lectura")
    approved = {(alias, ver): bytes.fromhex(digest) for alias, ver, digest in request["keys"]}
    reader = KeyProvider(mounts, approved)
    for alias, version in approved:
        reader.verify(alias.removeprefix("settlements_"), version)
    return sorted(purposes)


if __name__ == "__main__":
    request = json.load(sys.stdin)
    try:
        result = initialize(request) if request["role"] == "platform-init" else read(request)
    except KeyUnavailable:
        print("KEY_UNAVAILABLE")
        sys.exit(3)
    print(json.dumps(result))
