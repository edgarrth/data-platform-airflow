"""Proceso FastAPI aislado para verificar el campo sin recibir el keyset raw."""

import hashlib
import json
import sys
from dataclasses import replace
from importlib.metadata import version
from pathlib import Path

import fastapi
import tink
from pe.axiz.data_engineering.security.crypto import (
    FieldContext,
    RawContext,
    decrypt_sensitive_field,
)
from pe.axiz.data_engineering.security.crypto.keysets import KeyProvider, KeyUnavailable


def main():
    request = json.load(sys.stdin)
    allowed = {
        ("settlements_field", ver): bytes.fromhex(digest)
        for ver, digest in request["approved"].items()
    }
    reader = KeyProvider({"field": Path(request["mount"])}, allowed)
    try:
        reader.raw(RawContext(**request["raw_context"]))
    except KeyUnavailable:
        pass
    else:
        raise RuntimeError("Acceso raw indebido")
    verified = []
    for fields, expected, stored in request["rows"]:
        context = FieldContext(**fields)
        ciphertext = bytes.fromhex(stored)
        key = reader.field(context)
        value = decrypt_sensitive_field(ciphertext, context, key)
        if hashlib.sha256(value.encode()).hexdigest() != expected:
            raise ValueError("Valor revelado distinto del oráculo")
        for attrs in ({"record_id": "s2"}, {"record_version": "2"}, {"contract_version": "3"}):
            try:
                decrypt_sensitive_field(ciphertext, replace(context, **attrs), key)
            except tink.TinkError:
                continue
            raise ValueError("Se aceptó un contexto incorrecto")
        verified.append(context.keyset_version)
    print(
        json.dumps({"verified": verified, "fastapi": fastapi.__version__, "tink": version("tink")})
    )


if __name__ == "__main__":
    main()
