"""Contrasta los permisos efectivos de lectura, publicación y administración en OM."""

from contextlib import closing

from scripts.evidence import ROOT, record

API = "http://127.0.0.1:8585/api/v1/"


def main():
    from pe.axiz.pipelines.jobs.python.governance.access import READER, check_reader
    from pe.axiz.pipelines.jobs.python.governance.catalog import PUBLISHER, Catalog

    private = ROOT / ".secrets/platform/runtime"
    with (
        closing(Catalog(READER, (private / "om_catalog_reader").read_bytes(), API)) as reader,
        closing(Catalog(PUBLISHER, (private / "om_publish").read_bytes(), API)) as writer,
    ):
        table = reader.entity("tables", "edep_lake.edep.gold.fct_payments")
        namespace = reader.entity("databaseSchemas", "edep_lake.edep.gold")
        basic = {
            table["fullyQualifiedName"]: check_reader(reader, table),
            namespace["fullyQualifiedName"]: check_reader(reader, namespace, "databaseSchema"),
        }
        editing = writer.get(f"permissions/table/{table['id']}")
        operations = {p["operation"]: p["access"] for p in editing["permissions"]}
        if operations.get("EditDescription") != "allow":
            raise PermissionError("El publicador no puede mantener la ficha")
        for resource in ("user", "role", "policy", "databaseSchema"):
            data = writer.get(f"permissions/{resource}")
            guards = {p["operation"]: p["access"] for p in data["permissions"]}
            if not all(
                guards.get(key) == "deny" for key in ("Create", "Delete", "EditDescription")
            ):
                raise PermissionError("La cuenta de publicación tiene permisos administrativos")
        path = record(
            "metadata-access",
            dict(status="PASS", assets=basic, writer=operations["EditDescription"]),
        )
        print(path.relative_to(ROOT))


if __name__ == "__main__":
    main()
