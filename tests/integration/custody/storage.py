"""Selección de endpoints y recuperación de arranque del cliente RustFS."""

from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError, EndpointConnectionError

from infrastructure.init import storage
from scripts.lakehouse import catalog


def test_bucket_provisioning_waits_for_rustfs_and_preserves_existing_buckets(monkeypatch):
    monkeypatch.setattr(storage.time, "sleep", Mock())
    s3 = Mock()
    s3.list_buckets.side_effect = [
        EndpointConnectionError(endpoint_url="http://rustfs:9000"),
        {"Buckets": [{"Name": "bronze"}]},
    ]
    storage.ensure_buckets(s3)
    assert [call.kwargs["Bucket"] for call in s3.create_bucket.call_args_list] == [
        name for name in storage.BUCKETS if name != "bronze"
    ]
    s3.list_buckets.side_effect = ClientError(
        {"ResponseMetadata": {"HTTPStatusCode": 403}, "Error": {"Code": "AccessDenied"}},
        "ListBuckets",
    )
    with pytest.raises(ClientError, match="AccessDenied"):
        storage.ensure_buckets(s3)


def test_storage_client_uses_the_configured_runtime_endpoint(monkeypatch):
    client = Mock()
    monkeypatch.setattr(boto3, "client", client)
    monkeypatch.setattr(catalog, "STORAGE", "http://rustfs:9000")
    credentials = {"AccessKeyId": "fixture", "SecretAccessKey": "fixture"}

    catalog.storage(credentials)
    assert client.call_args.kwargs["endpoint_url"] == "http://rustfs:9000"
    catalog.storage(credentials, endpoint="http://127.0.0.1:49000")
    assert client.call_args.kwargs["endpoint_url"] == "http://127.0.0.1:49000"
