"""Acceso de P19 y P22 al almacenamiento del laboratorio."""

import boto3
from botocore.config import Config

from ...spark.runtime import config


def credentials():
    creds = config("lab_storage")
    return creds["login"], creds["password"], creds["extra"]["session_token"]


def client():
    key, secret, token = credentials()
    return boto3.client(
        "s3",
        endpoint_url="http://rustfs:9000",
        region_name="us-east-1",
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        aws_session_token=token,
        config=Config(
            s3={"addressing_style": "path"},
            connect_timeout=3,
            read_timeout=8,
            retries={"total_max_attempts": 3, "mode": "standard"},
        ),
    )
