"""Acceso básico al catálogo con denegación explícita de cambios heredados."""

READER = "edep_catalog_reader"
ROLE = "EdepCatalogReader"
POLICY = "EdepCatalogRead"
DATA_ASSETS = ["table", "databaseSchema", "database", "glossaryTerm", "glossary", "mlmodel"]
ADMIN_RESOURCES = ["user", "team", "role", "policy", "databaseService"]


def provision_reader(admin, password):
    policy = admin.put(
        "policies",
        name=POLICY,
        description="Consulta de metadatos básicos del laboratorio",
        rules=[
            dict(
                name="read_metadata",
                effect="allow",
                resources=DATA_ASSETS,
                operations=["ViewBasic"],
            ),
            dict(
                name="deny_mutations",
                effect="deny",
                resources=DATA_ASSETS + ADMIN_RESOURCES,
                operations=["Create", "Delete", "EditAll"],
            ),
            dict(
                name="deny_table_details",
                effect="deny",
                resources=["table"],
                operations=["ViewSampleData", "ViewDataProfile", "ViewQueries"],
            ),
        ],
    )
    role = admin.put("roles", name=ROLE, policies=[policy["name"]])
    user = admin.entity("users", READER, missing=True, fields="roles")
    if not user:
        admin.call(
            "POST",
            "users",
            dict(
                name=READER,
                email=READER + "@openmetadata.org",
                displayName="Lector de metadatos EDEP",
                roles=[role["id"]],
                isAdmin=False,
                password=password,
                confirmPassword=password,
                createPasswordType="ADMIN_CREATE",
            ),
        )
        user = admin.entity("users", READER, fields="roles")
    if user.get("isAdmin") or {current["name"] for current in user["roles"]} != {ROLE}:
        raise PermissionError("El lector del catálogo tiene privilegios incompatibles")
    return user["id"]


def check_reader(api, asset, resource="table"):
    effective = api.get(f"permissions/{resource}/{asset['id']}")
    operations = {entry["operation"]: entry["access"] for entry in effective["permissions"]}
    if operations.get("ViewBasic") != "allow" or not all(
        operations.get(key) == "deny" for key in ("Delete", "EditDescription")
    ):
        raise PermissionError("Permisos efectivos inesperados en el catálogo")
    return {key: operations[key] for key in ("ViewBasic", "Delete", "EditDescription")}
