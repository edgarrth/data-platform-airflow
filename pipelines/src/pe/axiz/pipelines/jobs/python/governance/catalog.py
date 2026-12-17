"""Cliente de catálogo. Las tareas sólo usan la identidad de publicación."""

import base64
import time
from pathlib import Path
from urllib.parse import quote

import requests

from . import (
    additional_sources,
    bronze_assets,
    insights,
    lineage_events,
    source_assets,
    stream_assets,
)
from .access import ADMIN_RESOURCES
from .ownership import ensure_organization
from .vocabulary import ensure_vocabulary

API = "http://openmetadata-server:8585/api/v1/"
PUBLISHER = "edep_publisher"


class Catalog:
    def __init__(self, user=PUBLISHER, password=None, base=API, *, login_attempts=1):
        if login_attempts < 1:
            raise ValueError("Se requiere al menos un intento de autenticación")
        self.base = base
        if password is None:
            password = Path("/run/secrets/om_publish").read_bytes()
        credentials = {
            "email": user + "@openmetadata.org",
            "password": base64.b64encode(password).decode(),
        }
        self.session = requests.Session()
        self.session.trust_env = False
        try:
            for attempt in range(login_attempts):
                try:
                    auth = self.session.post(
                        self.base + "users/login", json=credentials, timeout=12
                    )
                    auth.raise_for_status()
                    self.session.headers.update(
                        Authorization="Bearer " + auth.json()["accessToken"]
                    )
                    break
                except (requests.ConnectionError, requests.Timeout):
                    if attempt + 1 == login_attempts:
                        raise
                    time.sleep(2)
        except Exception:
            self.session.close()
            raise

    def call(self, method, path, body=None, missing=False, **params):
        result = self.session.request(
            method, self.base + path, json=body, params=params, timeout=20
        )
        if missing and result.status_code == 404:
            return None
        result.raise_for_status()
        return result.json() if result.content else {}

    def get(self, path, **params):
        return self.call("GET", path, **params)

    def entity(self, path, name, **params):
        return self.get(path + "/name/" + quote(name, safe=""), **params)

    def put(self, path, **body):
        return self.call("PUT", path, body)

    def patch(self, path, entity_id, operations):
        response = self.session.patch(
            self.base + path + "/" + entity_id,
            headers={"Content-Type": "application/json-patch+json"},
            json=operations,
            timeout=20,
        )
        response.raise_for_status()

    def close(self):
        self.session.close()


PROFILE_RULE = dict(
    name="profile_silver_finance",
    effect="allow",
    resources=["table"],
    operations=["EditDataProfile"],
    condition=(
        "matchAnyServiceName('edep_lake') && matchAnyTag('Layer.Silver') "
        "&& matchAnyTag('EdepFinanzas.Liquidacion','EdepFinanzas.Pago','EdepFinanzas.Autorizacion')"
    ),
)


def provision(admin, password):
    # OpenMetadata valida las referencias de la condición al registrar la política.
    # En una instalación nueva todavía no existen el servicio ni las etiquetas.
    provision_assets(admin)
    provision_writer(admin, password)


def provision_assets(admin):
    admin.put(
        "services/storageServices",
        name=bronze_assets.SERVICE,
        serviceType="S3",
        description="Objetos y prefijos Bronze de RustFS mediante la API S3.",
    )
    admin.put(
        "services/storageServices",
        name=bronze_assets.SFTP_SERVICE,
        serviceType="CustomStorage",
        description="Ubicación de llegada SFTP del caso de custodia.",
    )
    admin.put(
        "services/databaseServices",
        name="edep_lake",
        serviceType="CustomDatabase",
        description="Iceberg REST sobre Polaris y RustFS",
    )
    admin.put(
        "databases", name="edep", service="edep_lake", description="Catálogo de datos sintéticos"
    )
    admin.put(
        "services/databaseServices",
        name="edep_pg",
        serviceType="Postgres",
        description="Proyecciones certificadas de pagos",
    )
    admin.put("databases", name="warehouse", service="edep_pg", description="Consumo de pagos")
    admin.put(
        "services/databaseServices",
        name=source_assets.SERVICE,
        serviceType="Postgres",
        description="PostgreSQL de origen de los datos financieros sintéticos.",
    )
    admin.put("databases", name="source", service=source_assets.SERVICE)
    admin.put("databaseSchemas", name="payments", database=source_assets.DATABASE)
    additional_sources.provision(admin)
    lineage_events.provision(admin)
    for schema in ("semantic_candidate", "semantic", "gold_store"):
        admin.put(
            "databaseSchemas",
            name=schema,
            database="edep_pg.warehouse",
            description="Proyecciones de pagos en " + schema,
        )
    admin.put(
        "services/mlmodelServices",
        name="edep_ml",
        serviceType="Sklearn",
        description="Modelos sintéticos de riesgo de pagos",
    )
    for name in ("silver", "gold", "gold_ml"):
        admin.put(
            "databaseSchemas",
            name=name,
            database="edep_lake.edep",
            description="Tablas Iceberg " + name,
        )
    admin.put(
        "services/messagingServices",
        name=stream_assets.SERVICE,
        serviceType="Kafka",
        description="Tópicos del broker verificados durante la inicialización.",
    )
    ensure_organization(admin)
    ensure_vocabulary(admin)
    assign_namespaces(admin)


def assign_namespaces(admin):
    for name, team, schemas in (
        ("edep_lake.edep", "data_governance", ("silver", "gold", "gold_ml")),
        ("edep_pg.warehouse", "payments_data", ("gold_store", "semantic_candidate", "semantic")),
        (source_assets.DATABASE, "payments_data", ("payments",)),
        (additional_sources.MONGO_DATABASE, "data_governance", ("default",)),
    ):
        ref = dict(type="team", id=admin.entity("teams", team)["id"])
        for schema in ("", *schemas):
            path = "databaseSchemas" if schema else "databases"
            fqn = name + "." + schema if schema else name
            doc = admin.entity(path, fqn, fields="owners")
            if not doc.get("owners"):
                admin.patch(
                    path,
                    doc["id"],
                    [
                        dict(op="test", path="/version", value=doc["version"]),
                        dict(op="add", path="/owners", value=[ref]),
                    ],
                )
                doc = admin.entity(path, fqn, fields="owners")
            if {o["id"] for o in doc["owners"]} != {ref["id"]}:
                raise ValueError("Revisar responsable de " + fqn)


def provision_writer(admin, password):
    role_name = "EdepMetadataWriter"
    policy = admin.put(
        "policies",
        name="EdepCatalogWrites",
        description="Publicación de fichas, linaje y resultados del laboratorio",
        rules=[
            dict(
                name="write_edep",
                effect="allow",
                resources=[
                    "table",
                    "testDefinition",
                    "testCase",
                    "testSuite",
                    "dataContract",
                    "metric",
                    "mlmodel",
                ],
                operations=[
                    "Create",
                    "ViewAll",
                    "EditDescription",
                    "EditTags",
                    "EditDomains",
                    "EditOwners",
                    "EditLineage",
                    "CreateTests",
                    "EditTests",
                    "EditEntityRelationship",
                    "EditTestDefinitionLibrary",
                ],
            ),
            dict(
                name="publish_bronze_catalog",
                effect="allow",
                resources=["container"],
                operations=["Create", "ViewAll", "EditLineage"],
                condition=(
                    f"matchAnyServiceName('{bronze_assets.SERVICE}','{bronze_assets.SFTP_SERVICE}')"
                ),
            ),
            dict(
                name="publish_kafka_topics",
                effect="allow",
                resources=["topic"],
                operations=["Create", "ViewAll", "EditLineage"],
                condition=f"matchAnyServiceName('{stream_assets.SERVICE}')",
            ),
            dict(
                name="publish_reference_endpoints",
                effect="allow",
                resources=["apiEndpoint"],
                operations=["Create", "ViewAll", "EditLineage"],
                condition=f"matchAnyServiceName('{additional_sources.API_SERVICE}')",
            ),
            dict(
                name="publish_openlineage_executions",
                effect="allow",
                resources=["pipeline"],
                operations=["Create", "ViewAll", "EditStatus"],
                condition="matchAnyServiceName('edep_airflow','edep_spark')",
            ),
            dict(
                name="protect_catalog_administration",
                effect="deny",
                resources=[
                    *ADMIN_RESOURCES,
                    "databaseSchema",
                    "database",
                    "mlmodelService",
                    "storageService",
                    "messagingService",
                    "apiService",
                    "apiCollection",
                    "pipelineService",
                ],
                operations=["Create", "Delete", "EditAll"],
            ),
            PROFILE_RULE,
            insights.RULE,
        ],
    )
    role = admin.put("roles", name=role_name, policies=[policy["name"]])
    user = admin.entity("users", PUBLISHER, missing=True, fields="roles")
    if not user:
        admin.call(
            "POST",
            "users",
            dict(
                name=PUBLISHER,
                email=PUBLISHER + "@openmetadata.org",
                displayName="Publicador de metadatos EDEP",
                roles=[role["id"]],
                isAdmin=False,
                password=password,
                confirmPassword=password,
                createPasswordType="ADMIN_CREATE",
            ),
        )
        user = admin.entity("users", PUBLISHER, fields="roles")
    if user.get("isAdmin"):
        raise PermissionError("La cuenta del publicador no puede ser administradora")
    if {r["name"] for r in user["roles"]} == {"DataSteward"}:
        response = admin.session.patch(
            admin.base + "users/" + user["id"],
            headers={"Content-Type": "application/json-patch+json"},
            json=[dict(op="replace", path="/roles", value=[dict(id=role["id"], type="role")])],
            timeout=15,
        )
        response.raise_for_status()
        user = admin.entity("users", PUBLISHER, fields="roles")
    if {r["name"] for r in user["roles"]} != {role_name}:
        raise PermissionError("Rol del publicador incompatible")
    insights.configure(admin, user)
