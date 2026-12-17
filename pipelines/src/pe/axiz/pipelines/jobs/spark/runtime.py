"""Cliente Spark Standalone. Únicamente el driver resuelve credenciales y descifra Bronze."""

import json
import os
from pathlib import Path

import boto3
import psycopg
import requests
from botocore.config import Config

from ..python.governance.lineage_transport import spark_settings

ROOT = Path("/run/secrets")


def config(name):
    return json.loads((ROOT / name).read_text())


def control():
    params = config("PG_PLATFORM_CONTROL")
    return psycopg.connect(
        host=params["host"],
        user=params["login"],
        password=params["password"],
        dbname=params["schema"],
        connect_timeout=10,
        autocommit=True,
    )


def warehouse():
    return psycopg.connect(
        host="postgres-platform",
        user="publisher",
        password=(ROOT / "publisher").read_text().strip(),
        dbname="warehouse",
        connect_timeout=10,
        autocommit=True,
    )


def storage(credential="OBJECT_STORAGE"):
    cfg = config(credential)
    return boto3.client(
        "s3",
        endpoint_url="http://rustfs:9000",
        region_name="us-east-1",
        aws_access_key_id=cfg["login"],
        aws_secret_access_key=cfg["password"],
        aws_session_token=cfg["extra"]["session_token"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=6, read_timeout=30),
    )


def session(name, *, lab=False):
    from pyspark.sql import SparkSession

    credentials = config("spark_storage")
    principal = json.loads(Path("/run/spark/client.json").read_text())
    endpoint = "http://polaris:8181/api/catalog"
    response = requests.post(
        endpoint + "/v1/oauth/tokens",
        headers={"Polaris-Realm": "POLARIS"},
        data={
            "grant_type": "client_credentials",
            "client_id": principal["clientId"],
            "client_secret": principal["clientSecret"],
            "scope": "PRINCIPAL_ROLE:ALL",
        },
        timeout=15,
    )
    response.raise_for_status()
    catalog = {
        "type": "rest",
        "rest.auth.type": "oauth2",
        "oauth2-server-uri": endpoint + "/v1/oauth/tokens",
        "uri": endpoint,
        "warehouse": "edep",
        "token": response.json()["access_token"],
        "scope": "PRINCIPAL_ROLE:ALL",
        "header.Polaris-Realm": "POLARIS",
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "client.region": "us-east-1",
        "s3.endpoint": "http://rustfs:9000",
        "s3.path-style-access": "true",
        "s3.access-key-id": credentials["login"],
        "s3.secret-access-key": credentials["password"],
        "s3.session-token": credentials["extra"]["session_token"],
    }
    settings = {
        "spark.driver.host": os.getenv("EDEP_DRIVER_HOST", "airflow-worker"),
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.ui.enabled": "false",
        "spark.ui.showConsoleProgress": "false",
        "spark.cores.max": "2",
        "spark.executor.cores": "1",
        "spark.executor.memory": "768m",
        "spark.executorEnv.PYSPARK_PYTHON": "/usr/local/bin/python3",
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.catalog.lake": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.redaction.regex": "(?i)secret|password|token|access[.]?key|credential|jaas",
        **spark_settings(),
    }
    if lab:
        from .lab import storage_options

        settings.update(storage_options())
    settings.update({"spark.sql.catalog.lake." + k: v for k, v in catalog.items()})
    spark = SparkSession.builder.appName("edep-" + name).config(map=settings).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
