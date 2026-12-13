"""Comprueba el contrato de los tópicos Kafka sobre el broker del laboratorio."""

from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType
from pe.axiz.pipelines.jobs.python.streaming.signals import ROUTES

from infrastructure.init.events import TIMESTAMP_TYPE, TOPICS, topic_config
from infrastructure.init.runtime import kafka


def check():
    broker = AdminClient(kafka("admin"))
    metadata = broker.list_topics(timeout=15)
    resources = [ConfigResource(ResourceType.TOPIC, name) for name in TOPICS]
    settings = broker.describe_configs(resources, request_timeout=15)
    if not ROUTES.keys() <= TOPICS.keys() or len(settings) != len(TOPICS):
        raise RuntimeError("Inventario de tópicos incompleto")
    for resource, future in settings.items():
        name = resource.name
        actual = future.result(timeout=18)
        if len(metadata.topics[name].partitions) != TOPICS[name]:
            raise ValueError("Particiones inesperadas en " + name)
        for key, value in topic_config(name).items():
            if actual[key].value != value:
                raise ValueError("Configuración incorrecta de " + key + " en " + name)
        if name.startswith("risk.") and actual[TIMESTAMP_TYPE].value != "LogAppendTime":
            raise ValueError("Reloj de retención incorrecto en " + name)
    print(len(settings), "tópicos comprobados,", len(ROUTES), "rutas de Bronze")


if __name__ == "__main__":
    check()
