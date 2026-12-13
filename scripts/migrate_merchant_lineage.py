"""Migración explícita de los dos enlaces de la antigua extensión artificial de vigencia."""

import argparse
import json
from contextlib import closing
from pathlib import Path

from pe.axiz.pipelines.jobs.python.governance.catalog import Catalog
from pe.axiz.pipelines.jobs.python.governance.inventory import BASE
from pe.axiz.pipelines.jobs.python.governance.lineage import (
    links,
    observed,
    pairs,
    reconcile,
    references,
)


def migrate(client, *, apply):
    def table(name):
        return client.entity("tables", BASE + name, fields="columns")

    target = table("gold.dim_merchant")
    merchants = table("silver.merchants")
    payments = table("silver.payments")
    path = "lineage/table/" + target["id"]

    def read():
        return client.get(path, upstreamDepth=1, downstreamDepth=0)

    graph = read()
    field = references(target)["valid_from"]
    obsolete = {(references(payments)["occurred_at"], field)}
    columns = links(merchants, target)
    wanted = pairs(columns)
    previous = wanted | {
        (references(merchants)[key], field) for key in ["merchant_id", "source_version"]
    }
    current = observed(graph, merchants, target)
    dependent = observed(graph, payments, target)
    for source in [merchants, payments]:
        edges = [
            x
            for x in graph["upstreamEdges"]
            if x["fromEntity"] == source["id"] and x["toEntity"] == target["id"]
        ]
        if len(edges) > 1 or any(
            any(
                v
                for k, v in (x.get("lineageDetails") or {}).items()
                if k
                not in {
                    "columnsLineage",
                    "source",
                    "createdAt",
                    "updatedAt",
                    "createdBy",
                    "updatedBy",
                }
            )
            for x in edges
        ):
            raise ValueError("Linaje manual o ambiguo. Conservar y revisar")
        if source == payments and edges and dependent != obsolete:
            raise ValueError("Arista de pagos desconocida")
    if current not in (wanted, previous) or dependent not in (set(), obsolete):
        raise ValueError("La versión de linaje no corresponde a esta migración")
    print(
        json.dumps(dict(target=target["id"], merchant=sorted(current), payments=sorted(dependent)))
    )
    if not apply:
        return
    if current == previous:
        client.put(
            "lineage",
            edge=dict(
                fromEntity=dict(type="table", id=merchants["id"]),
                toEntity=dict(type="table", id=target["id"]),
                lineageDetails=dict(columnsLineage=columns),
            ),
        )
    reconcile(client, merchants, target, write=False)
    if dependent:
        if observed(read(), payments, target) != obsolete:
            raise ValueError("Cambio concurrente de linaje")
        client.call("DELETE", f"lineage/table/{payments['id']}/table/{target['id']}")
    if any(
        x["fromEntity"] == payments["id"] and x["toEntity"] == target["id"]
        for x in read()["upstreamEdges"]
    ):
        raise ValueError("Persiste el vínculo anterior")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    with closing(
        Catalog(
            password=Path(".secrets/platform/runtime/om_publish").read_bytes(),
            base="http://127.0.0.1:8585/api/v1/",
        )
    ) as client:
        migrate(client, apply=args.apply)
