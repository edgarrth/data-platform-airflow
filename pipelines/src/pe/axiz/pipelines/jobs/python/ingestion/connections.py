"""Conexiones comunes de ingesta. El scheduler no consulta secretos al analizar DAGs."""

import boto3
import psycopg
from botocore.config import Config


def db():
    from airflow.sdk import Connection

    config = Connection.get("pg_platform_control")
    return psycopg.connect(
        host=config.host,
        port=config.port,
        dbname=config.schema,
        user=config.login,
        password=config.password,
        connect_timeout=6,
        autocommit=True,
    )


def storage():
    from airflow.sdk import Connection

    config = Connection.get("object_storage")
    return boto3.client(
        "s3",
        endpoint_url=f"http://{config.host}:{config.port}",
        aws_access_key_id=config.login,
        aws_secret_access_key=config.password,
        aws_session_token=config.extra_dejson.get("session_token"),
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            connect_timeout=5,
            read_timeout=20,
            retries={"max_attempts": 2},
        ),
    )
