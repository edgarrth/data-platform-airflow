"""Tópicos Kafka con entregas comprometidas en la capa Bronze."""

from ..streaming.signals import STREAM_PARTITIONS
from . import bronze_assets

SERVICE = "edep_kafka"


def committed(db):
    return [
        (topic, count)
        for topic, count in db.execute(
            """SELECT w.dataset, max(d.partition_id) + 1
               FROM control.stream_window w
               JOIN control.stream_delivery d USING(window_id, generation)
               WHERE w.dataset=d.topic AND w.dataset=ANY(%s)
                 AND w.closed_at IS NOT NULL AND w.record_count BETWEEN 1 AND 50000
                 AND d.manifest='stream/' || d.topic || '/generation=' || d.generation::text
                                 || '/' || encode(d.digest,'hex') || '.jsonl'
               GROUP BY w.dataset ORDER BY w.dataset""",
            (sorted(STREAM_PARTITIONS),),
        )
    ]


def source(client, name, owner, *, write):
    fqn = bronze_assets.qualified(SERVICE, name)
    count = STREAM_PARTITIONS[name]
    item = client.entity("topics", fqn, fields="owners,tags", missing=True)
    if item is None and write:
        client.put(
            "topics",
            service=SERVICE,
            name=name,
            partitions=count,
            replicationFactor=1,
            owners=[owner],
            tags=[bronze_assets.tag("Sensitivity.Restricted")],
        )
        item = client.entity("topics", fqn, fields="owners,tags")
    if (
        item is None
        or item.get("fullyQualifiedName") != fqn
        or (item.get("service") or {}).get("fullyQualifiedName") != SERVICE
        or item.get("partitions") != count
        or item.get("replicationFactor") != 1
        or item.get("deleted")
        or owner["id"] not in {ref["id"] for ref in item.get("owners") or ()}
        or "Sensitivity.Restricted" not in {tag["tagFQN"] for tag in item.get("tags") or ()}
    ):
        raise ValueError("Ficha Kafka divergente " + fqn)
    return item


def inventory(db, client, *, write):
    topics = committed(db)
    if not topics:
        return {}
    for name, observed in topics:
        if not 0 < observed <= STREAM_PARTITIONS[name]:
            raise ValueError("Partición Bronze fuera del tópico registrado " + name)
    owner = dict(type="team", id=client.entity("teams", "data_governance")["id"])
    bronze = bronze_assets.container(client, ("bronze",), owner, write=write)
    stream = bronze_assets.container(client, ("bronze", "stream"), owner, bronze, write=write)
    return {
        name: (
            source(client, name, owner, write=write),
            bronze_assets.container(client, ("bronze", "stream", name), owner, stream, write=write),
        )
        for name, _ in topics
    }


def link(db, client, *, write):
    assets = inventory(db, client, write=write)
    for source, target in assets.values():
        bronze_assets.verify_edges(
            client, [source], target, write=write, target_type="container", source_type="topic"
        )
    return assets
