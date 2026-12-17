"""Transporte de eventos OpenLineage para Airflow, Spark y G02."""

import json
import os
from pathlib import Path

TOPIC = "data.lineage.events.v1"


def kafka_config(user):
    return {
        "bootstrap.servers": os.getenv("EDEP_KAFKA", "kafka:9092"),
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "PLAIN",
        "sasl.username": user,
        "sasl.password": Path("/run/secrets", "kafka_" + user).read_text().strip(),
    }


def airflow_transport():
    config = kafka_config("producer")
    config.update({"enable.idempotence": True, "message.timeout.ms": 4500})
    return json.dumps({"type": "kafka", "topic": TOPIC, "config": config})


def spark_settings():
    if not Path("/run/secrets/kafka_producer").is_file():
        return {}
    config = kafka_config("producer")
    config["sasl.jaas.config"] = (
        "org.apache.kafka.common.security.plain.PlainLoginModule required "
        f"username={json.dumps(config.pop('sasl.username'))} "
        f"password={json.dumps(config.pop('sasl.password'))};"
    )
    serializer = "org.apache.kafka.common.serialization.StringSerializer"
    config.update(
        {
            "key.serializer": serializer,
            "value.serializer": serializer,
            "enable.idempotence": "true",
            "request.timeout.ms": "3000",
            "delivery.timeout.ms": "6000",
            "max.block.ms": "4000",
        }
    )
    return {
        "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
        "spark.openlineage.namespace": "edep-spark",
        "spark.openlineage.transport.type": "kafka",
        "spark.openlineage.transport.topicName": TOPIC,
        "spark.openlineage.facets.sql.disabled": "true",
        "spark.openlineage.facets.errorMessage.disabled": "true",
        **{"spark.openlineage.transport.properties." + k: v for k, v in config.items()},
    }
