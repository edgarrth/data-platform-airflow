"""P16. Candidato Iceberg no activo. DuckDB compara las capturas con la proyección de P14."""

from decimal import Decimal

import duckdb
from psycopg.types.json import Jsonb

from ..python.processing.plans import digest
from . import runtime
from .incremental import GRAINS, materialize

DIMENSIONS = {
    "dim_date": """SELECT explode(sequence(min(business_date),max(business_date),interval 1 day)) business_date FROM payments""",
    "dim_currency": "SELECT DISTINCT currency,target_currency FROM fx_rates",
    "dim_customer": "SELECT customer_id,segment,country FROM customers WHERE is_current",
    "dim_merchant": """SELECT sha2(record_id,256) merchant_key,merchant_id,name_synthetic,mcc,status,
    valid_from,
    valid_to,is_current FROM merchants WHERE NOT deleted""",
}

FACTS = {
    "fct_authorizations": """SELECT a.*,to_date(from_utc_timestamp(a.occurred_at,'America/Lima')) business_date
   FROM authorizations a""",
    "fct_payments": """SELECT p.*,m.merchant_key,m.mcc merchant_category FROM payments p JOIN dim_merchant m
    ON p.merchant_id=m.merchant_id AND p.occurred_at>=m.valid_from AND (m.valid_to IS NULL OR p.occurred_at<m.valid_to)""",
    "fct_settlements": """SELECT *,included AS included_adjustment_total,post AS post_adjustment_total,
  cast(included+post AS decimal(18,2)) AS adjustment_total FROM settlements""",
    "fct_disputes": """SELECT d.*,p.business_date FROM disputes d JOIN payments p USING(transaction_id)""",
}

MARTS = {
    "mart_daily_payment_metrics": """WITH a AS (
 SELECT business_date,currency,count(*) authorizations,count_if(status='APPROVED') approved FROM fct_authorizations GROUP BY 1,2),
 p AS (SELECT business_date,currency,count_if(status='CAPTURED') captures,
 sum(CASE WHEN status='CAPTURED' THEN amount ELSE 0 END) captured_amount FROM fct_payments GROUP BY 1,2)
 SELECT *,try_divide(approved*100.0,authorizations) authorization_approval_rate,
 try_divide(captured_amount,captures) average_ticket FROM a FULL JOIN p USING(business_date,currency)""",
    "mart_merchant_metrics": """WITH p AS (SELECT business_date,merchant_id,currency,count(*) captures,
 sum(amount) captured_amount,avg(amount) average_ticket FROM fct_payments WHERE status='CAPTURED' GROUP BY 1,2,3),
 s AS (SELECT business_date,merchant_id,currency,sum(fee) fees,sum(net_current) net FROM fct_settlements GROUP BY 1,2,3),
 d AS (SELECT business_date,merchant_id,currency,count(*) disputes FROM fct_disputes GROUP BY 1,2,3)
 SELECT p.*,s.fees,s.net,coalesce(d.disputes,0) disputes FROM p LEFT JOIN s USING(business_date,merchant_id,currency)
 LEFT JOIN d USING(business_date,merchant_id,currency)""",
    "mart_reconciliation": """SELECT business_date,merchant_id,currency,sum(net_expected) expected_net,
 sum(net_amount) reported_net,sum(post) explained,sum(net_current-net_expected-post) unexplained
 FROM fct_settlements GROUP BY 1,2,3""",
    "mart_risk_disputes": """WITH d AS (SELECT business_date,merchant_id,currency,sum(amount) disputed,
 count_if(status='LOST') losses,sum(CASE WHEN status='LOST' THEN amount ELSE 0 END) loss_amount
 FROM fct_disputes GROUP BY 1,2,3)
 SELECT m.business_date,m.merchant_id,m.currency,m.captures,m.disputes,
 coalesce(d.disputed,0) disputed,coalesce(d.losses,0) losses,coalesce(d.loss_amount,0) loss_amount,
 try_divide(100.0*coalesce(d.losses,0),m.captures) chargeback_rate
 FROM mart_merchant_metrics m LEFT JOIN d USING(business_date,merchant_id,currency)""",
}


def verify(spark, cuts, counts):
    with (
        runtime.warehouse() as target,
        duckdb.connect(
            config={"threads": "1", "memory_limit": "192MB", "enable_external_access": "false"}
        ) as check,
    ):
        check.execute("CREATE TABLE payments(day date,currency varchar,amount decimal(18,2))")
        key = cuts["payments"]["plan"]
        rows = target.execute(
            """SELECT payload->>'business_date',payload->>'currency',payload->>'amount'
         FROM silver_store.projection WHERE publication_id=%s AND dataset='payments' AND payload->>'status'='CAPTURED'""",
            (key,),
        ).fetchall()
        check.executemany("INSERT INTO payments VALUES (?,?,?)", rows)
        expected = check.execute(
            "SELECT day,currency,count(*),sum(amount) FROM payments GROUP BY 1,2 ORDER BY 1,2"
        ).fetchall()
    actual = spark.sql("""SELECT business_date,currency,captures,captured_amount
       FROM mart_daily_payment_metrics ORDER BY 1,2""").collect()
    if not expected or expected != [tuple(r) for r in actual]:
        raise ValueError("Diferencia entre Spark y DuckDB")
    for name, key in (
        ("fct_payments", "transaction_id"),
        ("fct_authorizations", "authorization_id"),
        ("fct_settlements", "settlement_id"),
        ("fct_disputes", "dispute_id"),
    ):
        if (
            spark.sql(f"SELECT count(distinct {key}) FROM {name}").first()[0] != counts[name]
            or spark.table(name[4:]).count() != counts[name]
        ):
            raise ValueError("Cardinalidad inválida en " + name)
    if spark.sql("SELECT coalesce(sum(abs(unexplained)),0) FROM mart_reconciliation").first()[
        0
    ] != Decimal("0"):
        raise ValueError("Diferencias en Gold")
    return dict(passed=True, engine="duckdb", groups=len(expected), captures=len(rows))


def build(release):
    with runtime.control() as db:
        db.execute("SELECT pg_advisory_lock(hashtextextended('gold.build',0))")
        cuts, sha, built = db.execute(
            "SELECT silver,input_hash,built_at FROM control.gold_candidate WHERE release_id=%s",
            (release,),
        ).fetchone()
        if digest(cuts) != sha:
            raise ValueError("Manifest modificado")
        if built:
            return
        db.execute(
            """UPDATE control.gold_candidate
               SET build_started_at=coalesce(build_started_at,clock_timestamp()) WHERE release_id=%s""",
            (release,),
        )
        spark = runtime.session("gold")
        try:
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
            for name in (
                "customers",
                "merchants",
                "fx_rates",
                "authorizations",
                "payments",
                "settlements",
                "disputes",
            ):
                src = "references" if name in {"customers", "merchants", "fx_rates"} else name
                snapshot = int(cuts[src]["snapshots"][name])
                spark.sql(
                    f"SELECT * FROM lake.silver.{name} VERSION AS OF {snapshot}"
                ).createOrReplaceTempView(name)
            snapshots = {}
            counts = {}
            changes = {}
            for name, sql in {**DIMENSIONS, **FACTS, **MARTS}.items():
                output = spark.sql(sql)
                table = f"lake.gold.{name}"
                output.persist()
                try:
                    frozen, change = materialize(spark, table, output, GRAINS[name], partition=True)
                finally:
                    output.unpersist()
                snapshots[name] = change["snapshot"]
                changes[name] = change
                frozen.createOrReplaceTempView(name)
                counts[name] = change["rows"]
            for name, snapshot in cuts.get("risk_history", {}).get("marts", {}).items():
                history = spark.sql(f"SELECT * FROM lake.gold.{name} VERSION AS OF {int(snapshot)}")
                count = history.count()
                if not count or history.where(
                    "adverse_outcomes>mature_observations OR mature_observations>observations "
                    "OR exposure_at_risk>exposure OR cohort_date>as_of"
                ).take(1):
                    raise ValueError("Agregado histórico de riesgo fuera de contrato")
                snapshots[name] = snapshot
                counts[name] = count
            evaluation = cuts.get("risk_evaluation")
            if evaluation:
                from ..python.governance.fields import RISK_EVALUATION_MART

                source = int(evaluation["source_snapshot"])
                rows = spark.sql(f"""WITH latest AS (
                    SELECT *, row_number() OVER (
                        PARTITION BY model_id,candidate_id,channel,week_start,week_end
                        ORDER BY as_of DESC,evaluation_revision DESC,source_id
                    ) AS position
                    FROM lake.gold_ml.risk_aggregates VERSION AS OF {source}
                ) SELECT source_id,model_id,candidate_id,evaluation_revision,
                    label_release_id,to_date(from_utc_timestamp(as_of,'America/Lima')) as_of,
                    channel,week_start,week_end,state,eligible AS observations,
                    count AS mature_observations,positive_count AS adverse_outcomes,
                    CASE model_id WHEN 'credit_risk_scoring' THEN 90
                        WHEN 'transaction_fraud_detection' THEN 30
                        WHEN 'merchant_risk_scoring' THEN 60 END AS horizon_days,
                    CAST(observed_adverse_rate AS DECIMAL(24,8)) observed_adverse_rate,
                    CAST(scored_exposure AS DECIMAL(24,2)) scored_exposure,
                    CAST(probability_weighted_exposure AS DECIMAL(24,8)) probability_weighted_exposure,
                    CAST(weighted_probability AS DECIMAL(24,8)) weighted_probability,
                    CAST(synthetic_lgd AS DECIMAL(24,8)) synthetic_lgd,
                    CAST(expected_loss AS DECIMAL(24,2)) expected_loss,
                    CAST(fraud_amount_detected AS DECIMAL(24,2)) fraud_amount_detected,
                    CAST(fraud_amount_missed AS DECIMAL(24,2)) fraud_amount_missed,
                    CAST(fpr AS DECIMAL(24,8)) fpr
                    FROM latest WHERE position=1""")
                if rows.where(
                    "horizon_days IS NULL OR week_start IS NULL OR week_end IS NULL "
                    "OR channel IS NULL OR channel NOT IN ('BATCH','REALTIME') OR as_of IS NULL "
                    "OR week_end>as_of OR observations IS NULL OR mature_observations IS NULL "
                    "OR state IS NULL OR state NOT IN ('HEALTHY','DEGRADED','CRITICAL','INSUFFICIENT_DATA')"
                ).take(1):
                    raise ValueError("Evaluación de riesgo incompatible con el corte")
                _, change = materialize(
                    spark,
                    "lake.gold." + RISK_EVALUATION_MART,
                    rows,
                    ("source_id",),
                    partition=False,
                )
                snapshots[RISK_EVALUATION_MART] = change["snapshot"]
                counts[RISK_EVALUATION_MART] = change["rows"]
                changes[RISK_EVALUATION_MART] = change
            report = verify(spark, cuts, counts)
            report["materializations"] = changes
            with db.transaction():
                db.execute(
                    """UPDATE control.gold_candidate SET snapshots=%s,counts=%s,verification=%s,built_at=clock_timestamp()
                  WHERE release_id=%s AND built_at IS NULL""",
                    (Jsonb(snapshots), Jsonb(counts), Jsonb(report), release),
                )
                db.execute(
                    """INSERT INTO control.metadata_outbox(event_id,entity_key,event_type,payload)
                  VALUES (%s,'gold','GOLD_CANDIDATE',%s)""",
                    (release, Jsonb(dict(release_id=str(release), snapshots=snapshots))),
                )
            print("GOLD_CANDIDATE", counts, report)
        finally:
            spark.stop()
