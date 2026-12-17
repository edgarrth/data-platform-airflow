"""G02 consume ejecuciones sin delegar la certificación de aristas al extractor."""

import json
import logging
import re
from datetime import datetime
from urllib.parse import quote
from uuid import UUID

from .lineage_transport import TOPIC, kafka_config

SERVICES = {
    "edep-airflow": ("edep_airflow", "Airflow"),
    "edep-spark": ("edep_spark", "CustomPipeline"),
}
STATUS = {"COMPLETE": "Successful", "FAIL": "Failed", "ABORT": "Failed"}
LOG = logging.getLogger(__name__)


def provision(admin):
    for name, kind in SERVICES.values():
        admin.put("services/pipelineServices", name=name, serviceType=kind)


def execution(raw):
    """Normaliza exclusivamente la identidad, el tiempo y el estado terminal."""
    if len(raw) > 1_000_000:
        raise ValueError("Evento OpenLineage fuera de tamaño")
    item = json.loads(raw)
    if not isinstance(item, dict):
        raise ValueError("Se requiere un objeto OpenLineage")
    if item.get("eventType") not in STATUS:
        return None
    job = item["job"]
    namespace, name = job["namespace"], job["name"]
    if namespace not in SERVICES:
        return None
    if not re.fullmatch(r"[\w][\w.-]{0,127}", name, flags=re.ASCII):
        # Las consultas hijas de Spark pueden incluir el sitio de llamada en el nombre.
        # El evento raíz de la aplicación tiene el nombre estable que configuró el driver.
        return None
    finished = datetime.fromisoformat(item["eventTime"].replace("Z", "+00:00"))
    if finished.tzinfo is None:
        raise ValueError("Evento OpenLineage sin zona horaria")
    return (
        SERVICES[namespace][0],
        name,
        dict(
            executionId=str(UUID(item["run"]["runId"])),
            timestamp=int(finished.timestamp() * 1000),
            executionStatus=STATUS[item["eventType"]],
            taskStatus=[],
        ),
    )


def publish(client, event, pipelines):
    service, name, status = event
    key = service, name
    if key not in pipelines:
        entity_name = f'"{name}"' if "." in name else name
        item = client.entity("pipelines", f"{service}.{entity_name}", missing=True) or client.put(
            "pipelines", name=name, service=service
        )
        pipelines[key] = "pipelines/" + quote(item["fullyQualifiedName"], safe="") + "/status"
    path = pipelines[key]

    def confirmed():
        result = client.get(path, startTs=status["timestamp"] - 1, endTs=status["timestamp"] + 1)
        for row in result["data"]:
            if row["timestamp"] == status["timestamp"]:
                if (
                    row["executionStatus"] != status["executionStatus"]
                    or row.get("executionId") != status["executionId"]
                ):
                    raise ValueError("Colisión entre ejecuciones OpenLineage")
                return True
        return False

    if confirmed():
        return
    client.put(path, **status)
    if not confirmed():
        raise ValueError("Ejecución OpenLineage sin lectura de vuelta")


def consume(client):
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    config = kafka_config("reader")
    config.update(
        {
            "group.id": "edep-openmetadata-openlineage",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 240000,
        }
    )
    consumer = Consumer(config)
    pipelines = {}
    published = ignored = 0
    try:
        consumer.subscribe([TOPIC])
        for _ in range(10):
            messages = consumer.consume(num_messages=15, timeout=6)
            if not messages:
                break
            offsets = {}
            for message in messages:
                if error := message.error():
                    raise KafkaException(error)
                part = message.partition()
                try:
                    event = execution(message.value())
                except (KeyError, TypeError, ValueError):
                    LOG.warning("Evento OpenLineage inválido en %s:%s", part, message.offset())
                    event = None
                if event:
                    publish(client, event, pipelines)
                    published += 1
                else:
                    ignored += 1
                offsets[part] = TopicPartition(TOPIC, part, message.offset() + 1)
            committed = consumer.commit(offsets=list(offsets.values()), asynchronous=False)
            for partition in committed:
                if partition.error:
                    raise KafkaException(partition.error)
        lag = 0
        assignment = consumer.assignment()
        for partition in consumer.committed(assignment, timeout=10) if assignment else []:
            low, high = consumer.get_watermark_offsets(partition, timeout=10)
            lag += high - max(low, partition.offset)
    finally:
        consumer.close()
    LOG.info("OpenLineage publicados=%s omitidos=%s pendientes=%s", published, ignored, lag)
    return {"published": published, "ignored": ignored, "lag": lag}
