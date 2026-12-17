"""Vincular el snapshot de Debezium a la evidencia de origen y Bronze."""

from copy import deepcopy

import pytest

from scripts import mongo_checks as audit


@pytest.fixture
def baseline():
    access = {
        "roles": {
            "source_cdc": {"*": ["changeStream", "find", "listCollections"]},
            "source_catalog": {
                "*": ["listCollections"],
                "disputes": ["find", "listIndexes"],
                "investigations": ["find", "listIndexes"],
            },
            "source_seed": {
                k: ["find", "insert", "remove", "update"]
                for k in ("disputes", "investigations", "fraud_investigations")
            },
            "source_poll": {
                k: ["find"] for k in ("disputes", "investigations", "fraud_investigations")
            },
        },
        "images": {"disputes": True, "investigations": True},
        "empty": {"disputes": True, "investigations": True},
    }
    topics = {"disputes": 3, "investigations": 1}
    snap = dict(
        primary="rs0",
        states=["RUNNING", "RUNNING"],
        plugin={
            "class": "io.debezium.connector.mongodb.MongoDbConnector",
            "type": "source",
            "version": audit.VERSION,
        },
        config_sha256=audit.checksum(audit.CONFIG),
        collections={
            k: dict(
                count=n, operations={"r": n}, partitions={"0": [0, n - 1], "1": [0, 0], "2": [0, 1]}
            )
            for k, n in topics.items()
        },
    )
    distribution = dict(
        license="Apache-2.0", artifact=audit.DIGESTS["mongodb"], text="a" * 64, third_party="b" * 64
    )
    return (
        dict(access=access, distribution=distribution, snapshot=snap),
        topics,
        dict(stream={"cdc.mongo.source_disputes." + k: {"current": n} for k, n in topics.items()}),
    )


def test_snapshot_requires_exact_seed_and_bronze(baseline):
    report, seed, bronze = baseline
    assert audit.covered(report, seed, bronze)
    assert not audit.covered(report, {"disputes": 4}, bronze)
    bronze["stream"]["cdc.mongo.source_disputes.disputes"]["current"] = 4
    assert not audit.covered(report, seed, bronze)


@pytest.mark.parametrize(
    "path,value",
    [
        ("access.empty.disputes", False),
        ("access.images.investigations", False),
        ("access.roles.source_cdc.*", ["find", "insert"]),
        ("snapshot.states", ["RUNNING", "FAILED"]),
        ("snapshot.config_sha256", ""),
        ("snapshot.plugin.version", "otro"),
        ("distribution.artifact", ""),
        ("snapshot.collections.disputes.operations", {"c": 3}),
        ("snapshot.collections.investigations.partitions.2", [1, 2]),
        ("snapshot.collections.disputes.partitions.0", [0, 1]),
    ],
)
def test_changed_source_or_snapshot_is_rejected(baseline, path, value):
    report, seed, bronze = deepcopy(baseline)
    item = report
    *parents, key = path.split(".")
    for parent in parents:
        item = item[parent]
    item[key] = value
    assert not audit.covered(report, seed, bronze)
