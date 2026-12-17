"""Autorizar una resolución usando la recepción con features verificadas."""

import argparse
import getpass
import re
from uuid import uuid4

import psycopg


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("prediction_id", nargs="?")
    parser.add_argument("--revision", type=int)
    parser.add_argument("--receipt", type=int)
    parser.add_argument("--reason")
    parser.add_argument(
        "--list", action="store_true", help="Consultar disputas y observaciones admisibles"
    )
    parser.add_argument("--compose", action="store_true")
    args = parser.parse_args()
    if not args.list and (
        not re.fullmatch(r"[0-9a-f]{64}", args.prediction_id or "")
        or min(args.revision or 0, args.receipt or 0) < 1
        or not args.reason
    ):
        parser.error("Identidad, revisión o recepción inválida")
    with psycopg.connect(
        host="postgres-platform" if args.compose else "127.0.0.1",
        port=5432 if args.compose else 15432,
        dbname="platform_control",
        user="ml_validator",
        password=getpass.getpass("Clave de validador "),
        connect_timeout=6,
    ) as db:
        if args.list:
            print(
                db.execute(
                    """SELECT coalesce(json_agg(to_jsonb(d)), '[]')::text FROM (
                       SELECT * FROM ops_reporting.prediction_disputes
                       ORDER BY decision_at DESC,prediction_id,source_receipt LIMIT 100
                   ) d"""
                ).fetchone()[0]
            )
            return
        approval = uuid4()
        db.execute(
            """INSERT INTO ml_control.prediction_resolution_approval
               (approval_id,prediction_id,previous_revision,source_receipt,reason)
               VALUES (%s,%s,%s,%s,%s)""",
            (approval, args.prediction_id, args.revision, args.receipt, args.reason.strip()),
        )
    print("approval_id", approval)


if __name__ == "__main__":
    main()
