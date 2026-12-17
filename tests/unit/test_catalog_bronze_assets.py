from unittest.mock import Mock
from uuid import uuid4

import pytest
from pe.axiz.pipelines.jobs.python.governance import (
    bronze_assets,
    gate,
    inventory,
    source_assets,
    stream_assets,
)


class Metadata:
    def __init__(self):
        self.containers = {}
        self.topics = {}
        self.edges = []
        self.writes = 0
        self.owner_id = str(uuid4())

    def entity(self, collection, fqn, *, missing=False, **params):
        if collection == "teams":
            assert fqn == "data_governance"
            return {"id": self.owner_id}
        if collection == "topics":
            if missing:
                return self.topics.get(fqn)
            return self.topics[fqn]
        assert collection == "containers"
        assert params["fields"] == "owners,tags,parent"
        if missing:
            return self.containers.get(fqn)
        return self.containers[fqn]

    def put(self, collection, **body):
        self.writes += 1
        if collection == "lineage":
            edge = body["edge"]
            assert edge["fromEntity"]["type"] in ("container", "topic", "table")
            assert edge["toEntity"]["type"] in ("container", "table", "topic")
            self.edges.append(
                dict(fromEntity=edge["fromEntity"]["id"], toEntity=edge["toEntity"]["id"])
            )
            return
        if collection == "topics":
            fqn = bronze_assets.qualified(body["service"], body["name"])
            self.topics[fqn] = dict(
                body,
                id=str(uuid4()),
                fullyQualifiedName=fqn,
                service={"fullyQualifiedName": body["service"]},
            )
            return
        assert collection == "containers" and "dataModel" not in body
        parent = body.get("parent")
        base = (
            next(fqn for fqn, obj in self.containers.items() if obj["id"] == parent["id"])
            if parent
            else body["service"]
        )
        fqn = base + "." + bronze_assets.qualified(body["name"])
        self.containers[fqn] = dict(
            body,
            id=str(uuid4()),
            fullyQualifiedName=fqn,
            service={"fullyQualifiedName": body["service"]},
        )

    def get(self, collection, **params):
        assert collection.startswith("lineage/") and params["upstreamDepth"] == 1
        _, _, target = collection.split("/")
        edges = [edge for edge in self.edges if edge["toEntity"] == target]
        sources = {edge["fromEntity"] for edge in edges}
        known = {item["id"]: "container" for item in self.containers.values()}
        known.update({item["id"]: "topic" for item in self.topics.values()})
        return dict(
            upstreamEdges=edges,
            nodes=[dict(id=source, type=known.get(source, "table")) for source in sources],
        )

    def close(self):
        pass


def inputs(*datasets, protected=True):
    db = Mock()
    db.execute.return_value.fetchall.return_value = [(name,) for name in datasets]
    db.execute.return_value.fetchone.return_value = (protected,)
    return db


def test_registers_committed_bronze_idempotently():
    db = inputs("settlements")
    client = Metadata()
    leaves = bronze_assets.sync(db, client)
    container = leaves["settlements"]
    assert container["fullPath"] == "s3://bronze/payments/settlements/"
    assert container["parent"]["id"] == client.containers["edep_rustfs.bronze.payments"]["id"]
    assert len(client.containers) == 4
    assert bronze_assets.sync(db, client) == leaves
    assert client.writes == 4


def test_catalog_preserves_the_protected_sftp_to_bronze_route():
    db = inputs("settlements")
    client = Metadata()
    leaves = bronze_assets.sync(db, client)
    origin = leaves[bronze_assets.INBOUND]
    assert origin["fullPath"] == "sftp://sftp:2222/inbound/"
    assert origin["fullyQualifiedName"] == "edep_sftp.inbound"
    assert "CRY-SFTP-01" in origin["description"]
    assert {item["tagFQN"] for item in origin["tags"]} == {"Sensitivity.Restricted"}
    assert bronze_assets.link(db, client, {"silver.settlements": {"id": str(uuid4())}}) == 2


def test_rejects_missing_protected_capture():
    db = inputs("settlements", protected=False)
    client = Metadata()
    bronze_assets.sync(db, client)
    with pytest.raises(ValueError, match="captura SFTP protegida comprometida"):
        bronze_assets.link(db, client, {})
    assert client.writes == 3


@pytest.mark.parametrize(
    "replacement",
    [
        {"fullPath": "s3://different/"},
        {"prefix": "wrong/"},
        {"tags": []},
        {"parent": {"id": str(uuid4())}},
        {"service": None},
        {"owners": []},
        {"deleted": True},
    ],
)
def test_certification_rejects_modified_container(replacement):
    db = inputs("settlements")
    client = Metadata()
    leaves = bronze_assets.sync(db, client)
    leaves["settlements"].update(replacement)
    with pytest.raises(ValueError, match="Ficha Bronze divergente"):
        bronze_assets.sync(db, client, write=False)
    assert client.writes == 4


@pytest.mark.parametrize(
    "mutation", ["omit_edge", "extra_edge", "omit_container", "omit_source_edge", None]
)
def test_p26_revalidates_complete_physical_lineage_without_writes(monkeypatch, mutation):
    db = inputs(*bronze_assets.TARGETS)
    client = Metadata()
    leaves = bronze_assets.sync(db, client)
    tables = {
        "silver." + name: {"id": str(uuid4())}
        for names in bronze_assets.TARGETS.values()
        for name in names
    }
    source = {"id": str(uuid4())}
    monkeypatch.setattr(source_assets, "authorization_table", lambda *_, **__: source)
    monkeypatch.setattr(stream_assets, "committed", lambda _: [(source_assets.TOPIC, 1)])
    monkeypatch.setattr(
        inventory.additional_sources,
        "link",
        lambda *_, **__: (inventory.additional_sources.EXPECTED_EDGES, {}),
    )
    stream_assets.inventory(db, client, write=True)
    expected = (
        bronze_assets.EXPECTED_EDGES
        + source_assets.EDGES
        + 1
        + inventory.additional_sources.EXPECTED_EDGES
    )
    assert inventory.link_physical(db, client, tables, write=True) == expected
    writes = client.writes
    settle_target = tables["silver.settlements"]["id"]
    # Preserve legitimate table-to-table lineage during this physical check.
    client.edges.append(dict(fromEntity=str(uuid4()), toEntity=settle_target))
    context = dict(release="release", tables=len(tables))
    entity = client.entity
    monkeypatch.setattr(
        client,
        "entity",
        lambda coll, name, **params: (
            tables[name.removeprefix(gate.BASE)]
            if coll == "tables"
            else entity(coll, name, **params)
        ),
    )
    if mutation == "omit_edge":
        client.edges.pop(0)
    elif mutation == "extra_edge":
        client.edges.append(dict(fromEntity=leaves["disputes"]["id"], toEntity=settle_target))
    elif mutation == "omit_container":
        del client.containers[leaves["fees"]["fullyQualifiedName"]]
    elif mutation == "omit_source_edge":
        client.edges.remove(
            {"fromEntity": source["id"], "toEntity": leaves["authorizations"]["id"]}
        )
    monkeypatch.setattr(gate, "Catalog", lambda: client)
    monkeypatch.setattr(gate, "resolve", lambda _: context)
    monkeypatch.setattr(gate, "verified", lambda *_: True)
    monkeypatch.setattr(gate, "cuts", lambda _: tables)
    contracts = Mock(return_value=context["tables"])
    monkeypatch.setattr(gate, "contracts", contracts)
    if mutation:
        with pytest.raises(ValueError, match="Bronze"):
            gate.revalidate(db, "release")
        contracts.assert_not_called()
    else:
        gate.revalidate(db, "release")
        contracts.assert_called_once_with(db, client, write=False)
    assert client.writes == writes


def test_authorization_proof_rejects_an_unreconciled_window():
    db = Mock()
    batch, window, generation = (str(uuid4()) for _ in range(3))
    item = (batch, "s3://bronze/payments/authorizations/example", "a" * 64)
    batches = [dict(zip(("batch", "uri", "sha256"), item, strict=True))]
    windows = [dict(window_id=window, generation=generation, dataset=source_assets.TOPIC)]
    db.execute.return_value.fetchall.side_effect = [[item], []]
    with pytest.raises(ValueError, match="sin reconciliar"):
        source_assets.verified_inputs(db, batches, windows)
    db.execute.return_value.fetchall.side_effect = [[item], [(window, generation)]]
    assert source_assets.verified_inputs(db, batches, windows) == {
        "table": "edep_source_pg.source.payments.authorizations",
        "topic": 'edep_kafka."cdc.pg.source.payments.authorizations"',
    }


def test_catalog_preserves_kafka_topic_names_and_raw_paths(monkeypatch):
    db = Mock()
    client = Metadata()
    name = "payments.events.v1"
    monkeypatch.setattr(stream_assets, "committed", lambda _: [(name, 2)])
    assets = stream_assets.inventory(db, client, write=True)
    topic, container = assets[name]
    assert topic["fullyQualifiedName"] == 'edep_kafka."payments.events.v1"'
    assert container["fullyQualifiedName"] == 'edep_rustfs.bronze.stream."payments.events.v1"'
    assert topic["partitions"] == 3
    assert container["fullPath"] == "s3://bronze/stream/payments.events.v1/"
    assert len(client.containers) == 3
    assert stream_assets.link(db, client, write=True) == assets
    assert stream_assets.link(db, client, write=False) == assets
    writes = client.writes
    client.edges.clear()
    with pytest.raises(ValueError, match="Linaje físico Bronze"):
        stream_assets.link(db, client, write=False)
    assert client.writes == writes


def test_kafka_inventory_rejects_partition_outside_the_configured_topic(monkeypatch):
    monkeypatch.setattr(stream_assets, "committed", lambda _: [("risk.kpis.provisional.v1", 2)])
    client = Metadata()
    with pytest.raises(ValueError, match="Partición Bronze fuera"):
        stream_assets.inventory(Mock(), client, write=True)
    assert client.writes == 0
