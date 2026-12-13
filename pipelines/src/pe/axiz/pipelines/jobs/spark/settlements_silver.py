"""P11. Conformación de candidatos privados y MERGE de liquidaciones protegidas."""

from pyspark.sql import functions as F

TABLE = "lake.silver.settlements"
PROTECTED_SCHEMA = """
    settlement_id STRING,transaction_id STRING,gross_amount DECIMAL(18,2),
    fee DECIMAL(18,2),net_amount DECIMAL(18,2),currency STRING,business_date DATE,
    beneficiary_account_ciphertext BINARY,beneficiary_account_masked STRING,
    crypto_record_version STRING,crypto_profile_version STRING,
    crypto_contract_version STRING,crypto_keyset_ref STRING,crypto_keyset_version STRING
"""
PAYMENTS = "transaction_id STRING,merchant_id STRING,amount DECIMAL(18,2),currency STRING"
FEES = "fee_id STRING,merchant_id STRING,rate DECIMAL(12,8),effective_date DATE"
ADJUSTMENTS = """adjustment_id STRING,source_version BIGINT,settlement_id STRING,
    transaction_id STRING,merchant_id STRING,currency STRING,amount DECIMAL(18,2),
    settlement_inclusion STRING"""


def conform(spark, protected, payments, fees, adjustments):
    """Los insumos ya vienen acotados por ventana y ajustes vigentes y autorizados."""
    for name, frame, expected in (
        ("candidate", protected, PROTECTED_SCHEMA),
        ("payments", payments, PAYMENTS),
        ("fees", fees, FEES),
        ("adjustments", adjustments, ADJUSTMENTS),
    ):
        if frame.dtypes != spark.createDataFrame([], expected).dtypes:
            raise ValueError("Contrato incompatible de " + name)
        frame.createOrReplaceTempView("p11_" + name)
    bad = spark.sql("""
        WITH a AS (
            SELECT *, count(*) OVER (PARTITION BY adjustment_id) AS multiplicity
            FROM p11_adjustments
        )
        SELECT 1 FROM a LEFT JOIN p11_candidate c
          ON a.settlement_id=c.settlement_id AND a.transaction_id=c.transaction_id
           AND a.currency=c.currency
        LEFT JOIN p11_payments p ON p.transaction_id=c.transaction_id AND p.merchant_id=a.merchant_id
        WHERE c.settlement_id IS NULL OR p.transaction_id IS NULL OR a.multiplicity<>1
        OR a.adjustment_id IS NULL OR a.amount IS NULL OR a.source_version IS NULL
        OR a.source_version<1 OR a.settlement_inclusion IS NULL
        OR a.settlement_inclusion NOT IN ('INCLUDED','POST_SETTLEMENT') LIMIT 1
    """).take(1)
    if bad:
        raise ValueError("Ajuste sin vigencia o destino unívoco")
    return spark.sql("""
        WITH amounts AS (
            SELECT settlement_id,
                sum(CASE WHEN settlement_inclusion='INCLUDED' THEN amount ELSE 0 END) AS included,
                sum(CASE WHEN settlement_inclusion='POST_SETTLEMENT' THEN amount ELSE 0 END) AS post
            FROM p11_adjustments GROUP BY settlement_id
        ), matched AS (
            SELECT c.*,p.merchant_id,p.amount AS captured,p.currency AS payment_currency,
              f.fee_id,f.rate,
              dense_rank() OVER (PARTITION BY c.settlement_id ORDER BY f.effective_date DESC) AS priority,
              cast(coalesce(a.included,0) AS DECIMAL(18,2)) AS included,
              cast(coalesce(a.post,0) AS DECIMAL(18,2)) AS post
            FROM p11_candidate c LEFT JOIN p11_payments p ON p.transaction_id=c.transaction_id
            LEFT JOIN p11_fees f ON f.merchant_id=p.merchant_id AND f.effective_date<=c.business_date
            LEFT JOIN amounts a ON a.settlement_id=c.settlement_id
        )
        SELECT *,cast(gross_amount-fee+included AS DECIMAL(18,2)) AS net_expected,
           cast(gross_amount-fee+included+post AS DECIMAL(18,2)) AS net_current
        FROM matched WHERE priority=1
    """)


def validate(frame, expected_count):
    stats = frame.agg(
        F.count("*").alias("records"),
        F.countDistinct("settlement_id").alias("keys"),
        F.sum(
            F.when(
                F.expr("""
            captured=gross_amount AND gross_amount>=0 AND payment_currency=currency
            AND rate BETWEEN 0 AND 1 AND fee_id IS NOT NULL AND fee=bround(rate*captured,2)
            AND net_amount=net_expected AND net_current IS NOT NULL
            AND length(beneficiary_account_ciphertext)>0
            AND beneficiary_account_masked='SYN-ACCT-********'
            AND crypto_record_version IS NOT NULL AND crypto_contract_version='2'
            AND crypto_profile_version='1' AND crypto_keyset_ref='settlements_field'
            AND crypto_keyset_version RLIKE '^v[0-9]{4}$'
        """),
                1,
            ).otherwise(0)
        ).alias("valid"),
    ).first()
    if not expected_count or not stats.records == stats.keys == stats.valid == expected_count:
        raise ValueError("Conciliación de liquidaciones rechazada")


def merge(spark, frame, expected_count, revision):
    """Un único escritor por ventana. La revisión la asigna control al admitir los inputs."""
    if type(revision) is not int or revision < 1:
        raise ValueError("Revisión inválida")
    validate(frame, expected_count)
    output = frame.drop("captured", "priority", "payment_currency", "rate").withColumn(
        "silver_revision", F.lit(revision).cast("long")
    )
    output.createOrReplaceTempView("p11_validated")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {TABLE} USING iceberg PARTITIONED BY (business_date)
        TBLPROPERTIES ('format-version'='2','write.merge.mode'='copy-on-write')
        AS SELECT * FROM p11_validated WHERE false""")
    spark.sql(f"""MERGE INTO {TABLE} t USING p11_validated s
         ON t.settlement_id=s.settlement_id
         WHEN MATCHED AND t.silver_revision<s.silver_revision THEN UPDATE SET *
         WHEN NOT MATCHED THEN INSERT *""")
    return spark.sql(f"SELECT snapshot_id FROM {TABLE}.refs WHERE name='main'").first()[0]
