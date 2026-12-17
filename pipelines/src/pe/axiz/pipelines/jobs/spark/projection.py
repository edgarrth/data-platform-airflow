"""P26. Proyección sin activar de los snapshots verificados."""

from pyspark.sql import functions as F

from ..python.governance.fields import RISK_EVALUATION_MART
from ..python.governance.gate import resolve, verified
from ..python.processing.plans import digest
from . import runtime
from .gold import DIMENSIONS, FACTS, MARTS

SETTLEMENT_FIELDS = [
    "settlement_id",
    "transaction_id",
    "business_date",
    "currency",
    "gross_amount",
    "fee",
    "net_amount",
    "beneficiary_account_ciphertext",
    "beneficiary_account_masked",
    "crypto_record_version",
    "crypto_profile_version",
    "crypto_contract_version",
    "crypto_keyset_ref",
    "crypto_keyset_version",
    "merchant_id",
    "included_adjustment_total",
    "post_adjustment_total",
    "adjustment_total",
    "net_expected",
    "net_current",
]


def copy_table(db, frame, name, release, expected):
    protected = name == "fct_settlements"
    if protected:
        values = frame.select(*SETTLEMENT_FIELDS)
        command = (
            "COPY gold_store.fct_settlements(gold_release_id,"
            + ",".join(SETTLEMENT_FIELDS)
            + ") FROM STDIN"
        )
    else:
        values = frame.select(F.to_json(F.struct("*")))
        command = "COPY gold_store.projection(release_id,dataset,ordinal,payload) FROM STDIN"
    count = 0
    with db.cursor() as cursor, cursor.copy(command) as writer:
        for count, row in enumerate(values.toLocalIterator(), 1):
            if protected:
                writer.write_row(
                    (str(release), *(bytes(v) if isinstance(v, bytearray) else v for v in row))
                )
            else:
                writer.write_row((release, name, count, row[0]))
    if count != expected:
        raise ValueError("Cantidad proyectada incorrecta para " + name)


def stage(release):
    from psycopg.types.json import Jsonb

    with runtime.control() as db, runtime.warehouse() as target:
        ctx = resolve(db)
        if not verified(db, ctx) or ctx["release"] != str(release):
            raise ValueError("Falta gobierno verificable")
        snapshots, counts, report, inputs = db.execute(
            "SELECT snapshots,counts,verification,silver FROM control.gold_candidate WHERE release_id=%s",
            (release,),
        ).fetchone()
        risk = inputs.get("risk_history", {}).get("marts", {})
        measured = {RISK_EVALUATION_MART} if inputs.get("risk_evaluation") else set()
        if (
            not report.get("passed")
            or set(snapshots) != (set(DIMENSIONS) | set(FACTS) | set(MARTS) | set(risk) | measured)
            or {name: snapshots[name] for name in risk} != risk
        ):
            raise ValueError("Contrato Gold no válido")
        with target.transaction():
            target.execute("SELECT pg_advisory_xact_lock(hashtextextended('edep.gold.stage',0))")
            if target.execute(
                "SELECT 1 FROM ops.gold_release WHERE release_id=%s", (release,)
            ).fetchone():
                return
            target.execute(
                """INSERT INTO ops.gold_release(release_id,publication_id,snapshots,counts,status,checksum) VALUES (%s,%s,%s,%s,'STAGED',%s)""",
                (release, release, Jsonb(snapshots), Jsonb(counts), digest(snapshots)),
            )
            target.execute("SELECT ops.ensure_gold_partition(%s)", (release,))
            spark = runtime.session("project")
            try:
                for name, snapshot in snapshots.items():
                    frame = spark.sql(
                        f"SELECT * FROM lake.gold.{name} VERSION AS OF {int(snapshot)}"
                    )
                    copy_table(target, frame, name, release, counts[name])
            finally:
                spark.stop()
