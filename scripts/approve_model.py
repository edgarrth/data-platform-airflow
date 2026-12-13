"""Aprobación explícita por un validador. Este comando nunca activa el modelo."""

import argparse
import getpass
from uuid import UUID, uuid4

import psycopg


def approve(db, candidate, validation, reason, expected):
    with db.transaction():
        row = db.execute(
            """SELECT c.model_id FROM ml_control.validation v
          JOIN ml_control.candidate c USING(candidate_id)
          WHERE v.validation_id=%s AND c.candidate_id=%s AND v.decision='APPROVED'
          AND c.trainer<>session_user AND session_user='ml_validator'""",
            (validation, candidate),
        ).fetchone()
        if not row:
            raise PermissionError("Candidato o autorización incompatible")
        active = db.execute(
            "SELECT generation FROM ml_control.active WHERE model_id=%s", (row[0],)
        ).fetchone()
        if (active[0] if active else 0) != expected:
            raise ValueError("La generación cambió")
        key = uuid4()
        db.execute(
            """INSERT INTO ml_control.approval(approval_id,validation_id,reason,expected_generation)
        VALUES(%s,%s,%s,%s)""",
            (key, validation, reason, expected),
        )
        return key


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", type=UUID, required=True)
    parser.add_argument("--validation", type=UUID, required=True)
    parser.add_argument("--expected-generation", type=int, required=True)
    parser.add_argument("--reason", required=True)
    parser.add_argument("--compose", action="store_true")
    args = parser.parse_args()
    with psycopg.connect(
        host="postgres-platform" if args.compose else "127.0.0.1",
        port=5432 if args.compose else 15432,
        dbname="platform_control",
        user="ml_validator",
        password=getpass.getpass("Clave de validador "),
        connect_timeout=6,
        autocommit=True,
    ) as db:
        print(
            "approval_id",
            approve(db, args.candidate, args.validation, args.reason, args.expected_generation),
        )


if __name__ == "__main__":
    main()
