"""Autorizar la retransmisión de una liquidación en conflicto."""

import argparse
import getpass
import hashlib
from pathlib import Path
from uuid import UUID

import psycopg


def authorize(db, publication, receiver, expected, reason, evidence):
    with evidence.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").digest()
    with db.transaction():
        db.execute("SET LOCAL lock_timeout='5s'")
        return db.execute(
            "SELECT control.authorize_delivery_retransmission(%s,%s,%s,%s,%s)",
            (publication, receiver, expected, reason, digest),
        ).fetchone()[0]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication", type=UUID, required=True)
    parser.add_argument("--receiver", required=True)
    parser.add_argument("--expected-fence", type=int, required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--compose", action="store_true")
    parser.add_argument("--operator", default="delivery_operator")
    args = parser.parse_args()
    with psycopg.connect(
        host="postgres-platform" if args.compose else "127.0.0.1",
        port=5432 if args.compose else 15432,
        dbname="platform_control",
        user=args.operator,
        password=getpass.getpass("Clave del operador de entregas "),
        connect_timeout=6,
        autocommit=True,
    ) as db:
        fence = authorize(
            db, args.publication, args.receiver, args.expected_fence, args.reason, args.evidence
        )
        print("Versión autorizada", fence)


if __name__ == "__main__":
    main()
