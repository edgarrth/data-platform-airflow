"""Alta de clientes de laboratorio con permisos separados en Polaris y RustFS."""

import json
from pathlib import Path

import requests

STORAGE = "http://127.0.0.1:9000"
CATALOG = "http://127.0.0.1:8181/api/catalog"
MANAGEMENT = "http://127.0.0.1:8181/api/management/v1"
OAUTH = CATALOG + "/v1/oauth/tokens"
REGION = "us-east-1"
SCOPE = "PRINCIPAL_ROLE:ALL"


def token(client: dict) -> str:
    payload = {
        "grant_type": "client_credentials",
        "client_id": client["clientId"],
        "client_secret": client["clientSecret"],
        "scope": SCOPE,
    }

    # En frío, el primer intercambio OAuth puede coincidir con el arranque de
    # las JVM. Sólo se repite la petición de acceso, nunca la gestión de roles.
    def exchange(read_timeout):
        return requests.post(
            OAUTH,
            headers={"Polaris-Realm": "POLARIS"},
            data=payload,
            timeout=(5, read_timeout),
        )

    try:
        response = exchange(15)
    except requests.Timeout:
        response = exchange(30)
    response.raise_for_status()
    return response.json()["access_token"]


def storage(credentials: dict, service: str = "s3", endpoint=None):
    import boto3
    from botocore.config import Config

    return boto3.client(
        service,
        endpoint_url=STORAGE if endpoint is None else endpoint,
        region_name=REGION,
        aws_access_key_id=credentials["AccessKeyId"],
        aws_secret_access_key=credentials["SecretAccessKey"],
        aws_session_token=credentials.get("SessionToken"),
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 2},
            connect_timeout=5,
            read_timeout=15,
        ),
    )


def provision_storage(folder: Path) -> dict:
    """Crea dos buckets de ensayo y limita los clientes a sesiones STS de corta duración."""
    from botocore.exceptions import ClientError

    admin = {
        "AccessKeyId": (folder / "access").read_text(),
        "SecretAccessKey": (folder / "secret").read_text(),
    }
    root = storage(admin)
    buckets = ("lakehouse", "format-lab")
    available = {b["Name"] for b in root.list_buckets()["Buckets"]}
    for bucket in buckets:
        if bucket not in available:
            root.create_bucket(Bucket=bucket)
    users = {}
    for role in ("writer", "reader"):
        permissions = ["s3:GetObject", "s3:GetObjectVersion"]
        if role == "writer":
            permissions.extend(
                [
                    "s3:DeleteObject",
                    "s3:PutObject",
                    "s3:AbortMultipartUpload",
                    "s3:ListMultipartUploadParts",
                ]
            )
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": [
                        "s3:GetBucketLocation",
                        "s3:ListBucket",
                        "s3:ListBucketMultipartUploads",
                    ],
                    "Resource": ["arn:aws:s3:::" + b for b in buckets],
                },
                {
                    "Effect": "Allow",
                    "Action": permissions,
                    "Resource": ["arn:aws:s3:::" + b + "/*" for b in buckets],
                },
            ],
        }
        response = storage(admin, "sts").assume_role(
            RoleArn="arn:aws:iam::123456789012:role/" + role,
            RoleSessionName="edep-lab-" + role,
            DurationSeconds=3600,
            Policy=json.dumps(policy),
        )
        users[role] = {k: v for k, v in response["Credentials"].items() if k != "Expiration"}
    probe = {"Bucket": "lakehouse", "Key": "lab/probe.txt"}
    storage(users["writer"]).put_object(**probe, Body=b"g0")
    reader = storage(users["reader"])
    if reader.get_object(**probe)["Body"].read() != b"g0":
        raise ValueError("Lectura S3 inconsistente")
    try:
        reader.put_object(**probe, Body=b"denied")
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "AccessDenied":
            raise
    else:
        raise PermissionError("El lector S3 consiguió modificar un objeto")
    storage(users["writer"]).delete_object(**probe)
    return users


def provision_catalog(folder: Path) -> dict:
    """Crea el catálogo e identidades técnicas. No rota credenciales al reintentar."""
    root = json.loads((folder / "realm.json").read_text())["POLARIS"]
    bearer = token({"clientId": root["client-id"], "clientSecret": root["client-secret"]})
    headers = {"Polaris-Realm": "POLARIS", "Authorization": "Bearer " + bearer}

    def manage(method, path, payload, *, retry=False):
        response = requests.request(
            method, MANAGEMENT + path, headers=headers, json=payload, timeout=20
        )
        if retry and response.status_code == 409:
            return None
        if not response.ok:
            raise RuntimeError(
                f"{method} {path} devolvió {response.status_code} ({response.json().get('error', {}).get('type')})"
            )
        return response.json() if response.content else None

    manage(
        "POST",
        "/catalogs",
        {
            "catalog": {
                "name": "edep",
                "type": "INTERNAL",
                "readOnly": False,
                "properties": {"default-base-location": "s3://lakehouse/"},
                "storageConfigInfo": {
                    "storageType": "S3",
                    "endpoint": STORAGE,
                    "endpointInternal": "http://rustfs:9000",
                    "pathStyleAccess": True,
                    "region": REGION,
                },
            }
        },
        retry=True,
    )
    clients = {}
    for name in ("spark_writer", "duckdb_reader", "pyiceberg_reader", "lab_writer", "no_grants"):
        saved = folder / (name + ".json")
        if not saved.exists():
            created = manage(
                "POST",
                "/principals",
                {"principal": {"name": name}, "credentialRotationRequired": False},
            )
            with saved.open("x") as out:
                json.dump(created["credentials"], out)
        clients[name] = json.loads(saved.read_text())
        if name == "no_grants":
            continue
        role = {"name": name + "_role"}
        own = {"principalRole": role}
        grant = {"catalogRole": role}
        manage("POST", "/principal-roles", own, retry=True)
        manage("PUT", f"/principals/{name}/principal-roles", own, retry=True)
        manage("POST", "/catalogs/edep/catalog-roles", grant, retry=True)
        manage("PUT", f"/principal-roles/{role['name']}/catalog-roles/edep", grant, retry=True)
        privileges = ["CATALOG_READ_PROPERTIES", "CATALOG_READ_CONFIG"]
        if name.endswith("writer"):
            privileges.append("CATALOG_MANAGE_CONTENT")
        else:
            privileges.extend(
                [
                    "NAMESPACE_LIST",
                    "NAMESPACE_READ_PROPERTIES",
                    "TABLE_LIST",
                    "TABLE_READ_PROPERTIES",
                    "TABLE_READ_DATA",
                ]
            )
        for privilege in privileges:
            manage(
                "PUT",
                f"/catalogs/edep/catalog-roles/{role['name']}/grants",
                {"type": "catalog", "privilege": privilege},
                retry=True,
            )
    return clients
