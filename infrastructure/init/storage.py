"""Aprovisionamiento idempotente e inventario de objetos antes del alta de claves."""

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
    available = {row["Name"] for row in s3.list_buckets()["Buckets"]}
    for name in BUCKETS:
        if name not in available:
            s3.create_bucket(Bucket=name)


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
