"""La posición anterior pertenece a la misma generación, tópico y partición."""

import duckdb
import pytest
from pe.axiz.pipelines.jobs.python.streaming.reconcile import CHECK_CONTINUITY


@pytest.mark.parametrize(
    "previous,validated,offsets,expected",
    [
        (None, False, [5, 6], None),
        (4, True, [5, 6], None),
        (4, False, [5, 6], "UNVALIDATED"),
        (3, True, [5, 6], "BOUNDARY_GAP"),
        (4, True, [5, 7], "INTERNAL_GAP"),
        (None, False, [5, 8], "INTERNAL_GAP"),
    ],
)
def test_partition_predecessor(previous, validated, offsets, expected):
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("CREATE SCHEMA control")
        db.execute("""CREATE TABLE control.stream_delivery (
        generation TEXT, topic TEXT,partition_id INTEGER,kafka_offset BIGINT,window_id TEXT,
        PRIMARY KEY (generation,topic,partition_id,kafka_offset))""")
        db.execute("CREATE TABLE control.cdc_validation(window_id TEXT PRIMARY KEY)")
        db.executemany(
            "INSERT INTO control.stream_delivery VALUES (?,?,?,?,?)",
            [
                ("old", "authorizations", 0, 4, "unrelated"),
                ("active", "customers", 0, 4, "unrelated"),
                ("active", "authorizations", 1, 4, "unrelated"),
                ("active", "authorizations", 2, 0, "current"),
                *(("active", "authorizations", 0, k, "current") for k in offsets),
            ],
        )
        if previous is not None:
            db.execute(
                "INSERT INTO control.stream_delivery VALUES ('active','authorizations',0,?,'previous')",
                [previous],
            )
        if validated:
            db.execute("INSERT INTO control.cdc_validation VALUES ('previous')")
        assert db.execute(CHECK_CONTINUITY.replace("%s", "?"), ["current"]).fetchall() == (
            [(expected,)] if expected else []
        )
