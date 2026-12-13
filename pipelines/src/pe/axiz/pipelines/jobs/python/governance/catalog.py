"""Cliente de catálogo. Las tareas sólo usan la identidad de publicación."""

import base64
from pathlib import Path
from urllib.parse import quote

import requests

API = "http://openmetadata-server:8585/api/v1/"
PUBLISHER = "edep_publisher"


class Catalog:
    def __init__(self, user=PUBLISHER, password=None, base=API):
        self.base = base
        self.session = requests.Session()
        self.session.trust_env = False
        if password is None:
            password = Path("/run/secrets/om_publish").read_bytes()
        auth = self.session.post(
            self.base + "users/login",
            json=dict(
                email=user + "@openmetadata.org", password=base64.b64encode(password).decode()
            ),
            timeout=12,
        )
        auth.raise_for_status()
        self.session.headers.update(Authorization="Bearer " + auth.json()["accessToken"])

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

    def close(self):
        self.session.close()


def provision(admin, password):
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
            )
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
        "domains",
        name="PagosEDEP",
        domainType="Source-aligned",
        description="Pagos, liquidaciones y disputas sintéticas",
    )
    admin.put(
        "classifications",
        name="EdepProteccion",
        description="Clasificación operativa del laboratorio",
    )
    for name in ("Sintetico", "Restringido"):
        admin.put(
            "tags",
            name=name,
            classification="EdepProteccion",
            description="Datos del laboratorio de tipo " + name,
        )
    admin.put("glossaries", name="EdepFinanzas", description="Vocabulario financiero sintético")
    for name, description in {
        "Captura": "Pago capturado dentro de la autorización",
        "Liquidacion": "Neto informado tras comisiones y ajustes incluidos",
        "Disputa": "Reclamación asociada a una captura",
    }.items():
        admin.put("glossaryTerms", glossary="EdepFinanzas", name=name, description=description)
    admin.put(
        "dataProducts",
        name="EdepPagos",
        domains=["PagosEDEP"],
        description="Datos conformados de pagos y liquidaciones",
    )
