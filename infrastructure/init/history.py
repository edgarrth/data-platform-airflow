"""Extensión idempotente de los datos de origen. No resetea el seed de pagos."""

from pe.axiz.simulators.generator.history import history
from psycopg.types.json import Jsonb
from pymongo import UpdateOne

from infrastructure.init.events import DB
from infrastructure.init.runtime import mongo, pg


def seed(model):
    with pg("source", "source_seed") as source, source.transaction():
        if source.execute(
            "SELECT counts FROM payments.risk_seed WHERE seed_id=%s", (model.identity,)
        ).fetchone():
            return
        counts = {"credit": 0, "merchant": 0, "fraud": 0}
        with mongo("seed") as client:
            target = client[DB].fraud_investigations
            docs = []
            credit = []
            installments = []
            merchant = []
            for item in history(model):
                name = item["family"]
                counts[name] += 1
                if name == "fraud":
                    docs.append(
                        UpdateOne({"_id": item["source_id"]}, {"$setOnInsert": item}, upsert=True)
                    )
                    if len(docs) >= 1000:
                        target.bulk_write(docs, ordered=False)
                        docs.clear()
                    continue
                result = item.pop("outcome")
                if name == "credit":
                    credit.append((item["source_id"], item["customer_id"], item["t0"], Jsonb(item)))
                    installments.append((item["source_id"], Jsonb(result)))
                else:
                    merchant.append(
                        (
                            item["source_id"],
                            item["merchant_id"],
                            item["t0"],
                            Jsonb(item),
                            Jsonb(result),
                        )
                    )
            if docs:
                target.bulk_write(docs, ordered=False)
            if target.count_documents({}) != counts["fraud"]:
                raise ValueError("Población de investigaciones incompatible")
        for table, rows in (
            ("credit_exposure_history", credit),
            ("credit_installments", installments),
            ("merchant_obligations", merchant),
        ):
            with source.cursor().copy(f"COPY payments.{table} FROM STDIN") as writer:
                for row in rows:
                    writer.write_row(row)
        source.execute(
            "INSERT INTO payments.risk_seed(seed_id,counts) VALUES(%s,%s)",
            (model.identity, Jsonb(counts)),
        )
        print("Historial de riesgo confirmado", counts)
