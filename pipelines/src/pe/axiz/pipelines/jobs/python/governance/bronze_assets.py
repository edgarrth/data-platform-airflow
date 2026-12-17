"""Activos físicos Bronze respaldados por manifests comprometidos."""

from collections import defaultdict
from types import MappingProxyType

from ..bronze_paths import BATCH_ROOTS

SERVICE = "edep_rustfs"
SFTP_SERVICE = "edep_sftp"
SFTP_ORIGIN = "sftp://sftp:2222/inbound/"
INBOUND = "sftp.inbound"
SFTP_ORIGINALS = ("adjustments", "fees")
SFTP_DATASETS = frozenset((*SFTP_ORIGINALS, "settlements"))
TARGETS = MappingProxyType(
    {
        "authorizations": ("authorizations",),
        "settlements": ("settlements",),
        "fees": ("settlements",),
        "adjustments": ("settlements",),
        "master_data": ("customer_history", "merchant_history", "cards", "terminals"),
        "customer_fx": ("profiles", "fx_rates"),
        "disputes": ("disputes",),
    }
)
EXPECTED_ASSETS = len(BATCH_ROOTS) + 1
EXPECTED_EDGES = sum(map(len, TARGETS.values())) + len(SFTP_DATASETS)

if TARGETS.keys() != BATCH_ROOTS.keys() or any(
    path.count("/") != 1 or not all(path.split("/")) for path in BATCH_ROOTS.values()
):
    raise ValueError("Los prefijos y destinos Bronze deben corresponder a los mismos datasets")


def protected_capture(db):
    return db.execute("""
        SELECT EXISTS(
            SELECT FROM control.sftp_capture c JOIN control.sftp_observation o ON c.capture_id=o.candidate_id
            JOIN control.file_registry f ON f.file_id=c.file_id AND f.batch_id=c.capture_id
            JOIN control.data_batch b ON b.batch_id=f.batch_id
            JOIN control.data_publication p ON p.batch_id=b.batch_id AND p.dataset=b.dataset
              AND p.target_ref=b.manifest_uri
            WHERE o.source_id='sftp_settlements' AND o.dataset_id='settlements'
              AND f.source_id=o.source_id AND f.remote_path=o.remote_path
              AND b.dataset=o.dataset_id AND b.state='COMMITTED'
              AND p.target_type='BRONZE' AND p.status='COMMITTED'
              AND octet_length(p.manifest_sha256)=32 AND octet_length(c.ciphertext_sha256)=32
              AND starts_with(o.remote_path,'/inbound/')
              AND starts_with(c.object_uri,'s3://bronze/payments/settlements/')
        )
    """).fetchone()[0]


def sftp_inputs(db, datasets):
    sources = set()
    if "settlements" in datasets and protected_capture(db):
        sources.add("settlements")
    originals = sorted(set(SFTP_ORIGINALS) & datasets)
    if originals:
        rows = db.execute(
            """SELECT DISTINCT b.dataset
               FROM control.sftp_observation o JOIN control.data_batch b ON b.batch_id=o.candidate_id
               JOIN control.file_registry f ON f.batch_id=b.batch_id
               JOIN control.data_publication p ON p.batch_id=b.batch_id AND p.dataset=b.dataset
               WHERE b.dataset=ANY(%s) AND o.dataset_id=b.dataset AND b.state='COMMITTED'
                 AND f.source_id=o.source_id AND o.source_id='sftp_settlements'
                 AND f.remote_path=o.remote_path AND f.status='RAW_COMMITTED'
                 AND starts_with(o.remote_path,'/inbound/')
                 AND p.target_type='BRONZE' AND p.status='COMMITTED' AND p.target_ref=b.manifest_uri
                 AND starts_with(p.target_ref,'s3://bronze/payments/'||b.dataset||'/')""",
            (originals,),
        ).fetchall()
        sources.update(name for (name,) in rows if name in originals)
    return sources


def committed(db):
    names, paths = zip(*sorted(BATCH_ROOTS.items()), strict=True)
    rows = db.execute(
        """SELECT DISTINCT i.dataset
           FROM unnest(%s::text[],%s::text[]) AS i(dataset,prefix)
           JOIN control.data_publication p USING(dataset)
           JOIN control.data_batch b USING(batch_id)
           WHERE p.target_type='BRONZE' AND p.status='COMMITTED' AND b.state='COMMITTED'
             AND octet_length(p.manifest_sha256)=32
             AND starts_with(p.target_ref,'s3://bronze/'||i.prefix||'/')""",
        (list(names), list(paths)),
    ).fetchall()
    return {name: BATCH_ROOTS[name] for (name,) in rows}


def tag(name):
    return dict(tagFQN=name, labelType="Manual", state="Confirmed", source="Classification")


def qualified(*parts):
    return ".".join(f'"{part}"' if "." in part else part for part in parts)


def container(client, names, owner, parent=None, *, write, service=SERVICE, origin=None):
    name = names[-1]
    fqn = qualified(service, *names)
    current = client.entity("containers", fqn, fields="owners,tags,parent", missing=True)
    path = origin or ("s3://" + "/".join(names) + "/")
    prefix = "/".join(names[1:]) + "/" if len(names) > 1 else None
    tags = [tag("Sensitivity.Restricted")]
    if service == SERVICE:
        tags.append(tag("Layer.Bronze"))
    if current is None and write:
        body = dict(name=name, service=service, fullPath=path, tags=tags, owners=[owner])
        if origin:
            body["description"] = "Llegada SFTP de liquidaciones CRY-SFTP-01, comisiones y ajustes."
        if prefix:
            body["prefix"] = prefix
        if parent:
            body["parent"] = dict(id=parent["id"], type="container")
        client.put("containers", **body)
        current = client.entity("containers", fqn, fields="owners,tags,parent")
    observed_tags = {x["tagFQN"] for x in (current or {}).get("tags") or ()}
    if (
        current is None
        or current["fullyQualifiedName"] != fqn
        or current.get("fullPath") != path
        or (current.get("service") or {}).get("fullyQualifiedName") != service
        or (current.get("prefix") or None) != prefix
        or current.get("deleted", False)
        or (current.get("parent") or {}).get("id") != (parent["id"] if parent else None)
        or not {x["tagFQN"] for x in tags}.issubset(observed_tags)
        or {name for name in observed_tags if name.startswith("Layer.")}
        != ({"Layer.Bronze"} if service == SERVICE else set())
        or owner["id"] not in {reference["id"] for reference in current.get("owners") or ()}
    ):
        raise ValueError("Ficha Bronze divergente " + fqn)
    return current


def sync(db, client, *, write=True):
    paths = committed(db)
    if not paths:
        return {}
    owner = dict(type="team", id=client.entity("teams", "data_governance")["id"])
    parents = {("bronze",): container(client, ("bronze",), owner, write=write)}
    leaves = {}
    for dataset, path in sorted(paths.items()):
        domain, name = path.split("/")
        key = "bronze", domain
        if key not in parents:
            parents[key] = container(client, key, owner, parents[("bronze",)], write=write)
        leaves[dataset] = container(client, (*key, name), owner, parents[key], write=write)
    if sftp_inputs(db, leaves.keys()):
        leaves[INBOUND] = container(
            client,
            ("inbound",),
            owner,
            write=write,
            service=SFTP_SERVICE,
            origin=SFTP_ORIGIN,
        )
    return leaves


def verify_edges(client, sources, target, *, write, target_type="table", source_type="container"):
    path = f"lineage/{target_type}/" + target["id"]

    def inbound():
        graph = client.get(path, upstreamDepth=1, downstreamDepth=0)
        source_ids = {
            node["id"] for node in graph.get("nodes") or () if node["type"] == source_type
        }
        return [
            edge["fromEntity"]
            for edge in graph["upstreamEdges"]
            if edge["toEntity"] == target["id"] and edge["fromEntity"] in source_ids
        ]

    observed = inbound()
    expected = {source["id"] for source in sources}
    if write:
        for source in sources:
            if source["id"] not in observed:
                client.put(
                    "lineage",
                    edge=dict(
                        fromEntity=dict(type=source_type, id=source["id"]),
                        toEntity=dict(type=target_type, id=target["id"]),
                    ),
                )
        observed = inbound()
    if len(observed) != len(expected) or set(observed) != expected:
        raise ValueError("Linaje físico Bronze divergente")


def link(db, client, tables, *, write=True, sources=None, extra=None):
    sources = dict(sync(db, client, write=False) if sources is None else sources)
    inbound = sources.pop(INBOUND, None)
    if not write and sources.keys() != TARGETS.keys():
        raise ValueError("Faltan prefijos Bronze comprometidos")
    origins = sftp_inputs(db, sources.keys())
    if "settlements" in sources and "settlements" not in origins:
        raise ValueError("Falta una captura SFTP protegida comprometida")
    if not write and origins != SFTP_DATASETS:
        raise ValueError("Falta evidencia SFTP para comisiones o ajustes")
    if origins and inbound is None:
        raise ValueError("Falta el directorio de origen SFTP en el catálogo Bronze")
    expected = defaultdict(list)
    for name, assets in (extra or {}).items():
        expected[name].extend(assets)
    for dataset, source in sources.items():
        for name in TARGETS[dataset]:
            if "silver." + name in tables:
                expected["silver." + name].append(source)

    count = 0
    for dataset in sorted(origins):
        verify_edges(client, [inbound], sources[dataset], write=write, target_type="container")
        count += 1
    for name, table in tables.items():
        if name.startswith("silver."):
            verify_edges(client, expected[name], table, write=write)
            count += len(expected[name])
    return count
