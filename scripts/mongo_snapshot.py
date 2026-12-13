"""Contraste de la captura inicial de MongoDB en laboratorio, sin publicar offsets."""

import hashlib
import json
import time
from collections import Counter

import requests
from confluent_kafka import Consumer, TopicPartition

from infrastructure.init.connectors import BASE, SPECS
from infrastructure.init.runtime import DB, kafka, mongo


def get(path):
    response = requests.get(BASE + path, timeout=10)
    response.raise_for_status()
    return response.json()


def require(valid, label):
    if not valid:
        raise ValueError(label)


def verify():
    identity = "/connectors/edep-mongodb"
    expected = json.loads((SPECS / "mongodb.json").read_text())
    config = get(identity + "/config")
    require(
        config.pop("name", "edep-mongodb") == "edep-mongodb" and config == expected,
        "Configuración divergente",
    )
    require(
        config["capture.mode"] == "change_streams_update_full_with_pre_image"
        and config["capture.mode.full.update.type"] == "post_image",
        "Imágenes",
    )
    status = get(identity + "/status")
    states = [row["state"] for row in [status["connector"], *status["tasks"]]]
    require(states == ["RUNNING", "RUNNING"], "Tarea o conector")
    (plugin,) = [p for p in get("/connector-plugins") if p["class"] == expected["connector.class"]]
    with mongo("poll") as source:
        hello = source.admin.command("hello")
        require(hello["setName"] == "rs0" and hello["isWritablePrimary"], "Réplica")
        counts = {k: source[DB][k].count_documents({}) for k in ("disputes", "investigations")}
    result = dict(
        primary=hello["setName"],
        plugin=plugin,
        states=states,
        config_sha256=hashlib.sha256((SPECS / "mongodb.json").read_bytes()).hexdigest(),
        collections={},
    )
    consumer = Consumer(
        {
            **kafka("reader"),
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "group.id": "ready",
            "allow.auto.create.topics": False,
        }
    )
    try:
        for collection, target in counts.items():
            topic = f"cdc.mongo.{DB}.{collection}"
            metadata = consumer.list_topics(topic=topic, timeout=10).topics[topic]
            require(
                not metadata.error and set(metadata.partitions) == {0, 1, 2} and target > 0,
                "Particiones",
            )
            keys = set()
            offsets = {}
            ops = Counter()
            for part in sorted(metadata.partitions):
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=10)
                require(low == 0 and low <= high <= target, "Límites de snapshot")
                offsets[part] = [low, high]
                if high == low:
                    continue
                consumer.assign([TopicPartition(topic, part, low)])
                deadline = time.monotonic() + 40
                for pos in range(low, high):
                    msg = consumer.poll(max(0, min(10, deadline - time.monotonic())))
                    require(
                        msg
                        and not msg.error()
                        and msg.topic() == topic
                        and msg.partition() == part
                        and msg.offset() == pos,
                        "Hueco en entrega",
                    )
                    payload = json.loads(msg.value())["payload"]
                    source_id = payload["source"]
                    require(
                        source_id["db"] == DB
                        and source_id["collection"] == collection
                        and source_id["connector"] == "mongodb",
                        "Origen",
                    )
                    require(
                        payload["op"] == "r"
                        and payload["before"] is None
                        and payload["after"]
                        and msg.key(),
                        "Lectura inicial",
                    )
                    ops[payload["op"]] += 1
                    keys.add(msg.key())
                consumer.unassign()
            require(len(keys) == target == ops["r"], "Duplicados o ausencias")
            result["collections"][collection] = dict(
                count=target, operations=dict(ops), partitions=offsets
            )
    finally:
        consumer.close()
    return result


if __name__ == "__main__":
    print(json.dumps(verify(), indent=2))
