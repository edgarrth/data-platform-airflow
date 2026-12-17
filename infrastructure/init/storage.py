"""Aprovisionamiento idempotente e inventario de objetos antes del alta de claves."""

import time

from botocore.exceptions import (
    ClientError,
    ConnectionClosedError,
    ConnectTimeoutError,
    EndpointConnectionError,
    ReadTimeoutError,
)

BUCKETS = (
    "landing",
    "bronze",
    "silver",
    "lakehouse",
    "format-lab",
    "quarantine",
    "archive",
    "exports",
    "artifacts",
    "ml-artifacts",
)


def ensure_buckets(s3) -> None:
    deadline = time.monotonic() + 90
    while True:
        try:
            available = {row["Name"] for row in s3.list_buckets()["Buckets"]}
            for name in BUCKETS:
                if name not in available:
                    s3.create_bucket(Bucket=name)
            return
        except (
            EndpointConnectionError,
            ConnectTimeoutError,
            ReadTimeoutError,
            ConnectionClosedError,
        ):
            if time.monotonic() >= deadline:
                raise
        except ClientError as error:
            status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            if status not in {429, 500, 502, 503, 504} or time.monotonic() >= deadline:
                raise
        time.sleep(3)


def empty_project(s3) -> bool:
    """Fallar de forma cerrada ante objetos, versiones, marcas o cargas incompletas."""
    for bucket in BUCKETS:
        result = s3.list_object_versions(Bucket=bucket, MaxKeys=1)
        if result.get("Versions") or result.get("DeleteMarkers") or result.get("IsTruncated"):
            return False
        if s3.list_objects_v2(Bucket=bucket, MaxKeys=1).get("Contents"):
            return False
        if s3.list_multipart_uploads(Bucket=bucket, MaxUploads=1).get("Uploads"):
            return False
    return True
