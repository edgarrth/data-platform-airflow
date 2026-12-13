"""Inicialización idempotente del broker y las colecciones de la fuente documental."""

import time

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
    ResourceType,
)
from pymongo.errors import OperationFailure

DB = "source_disputes"
COLLECTIONS = ("disputes", "investigations")
TOPICS = {
    **{
        f"cdc.pg.source.payments.{table}": 3
        for table in ("customers", "merchants", "authorizations")
    },
    **{f"cdc.mongo.{DB}.{name}": 3 for name in COLLECTIONS},
    "payments.events.v1": 3,
    "payments.replay.v1": 3,
    "authorizations.events.v1": 3,
    "data.pipeline.events.v1": 3,
    "data.lineage.events.v1": 3,
    "data.dlq.v1": 3,
    "risk.predictions.v1": 3,
    "risk.alerts.v1": 3,
    "risk.kpis.provisional.v1": 1,
    "risk.correlations.v1": 3,
    "risk.velocity.v1": 3,
    "stream.benchmark.input.v1": 1,
    "stream.benchmark.output.v1": 1,
    "edep.seed.receipts": 1,
    "edep.connect.configs": 1,
    "edep.connect.offsets": 3,
    "edep.connect.status": 3,
}


TIMESTAMP_TYPE = "message.timestamp.type"


def topic_config(name):
    if name.startswith(("edep.connect.", "edep.seed.")):
        return {"cleanup.policy": "compact"}
    result = {"cleanup.policy": "delete"}
    # Flink conserva la fecha histórica en occurred_at. La retención se mide desde la entrega.
    if name.startswith("risk."):
        result[TIMESTAMP_TYPE] = "LogAppendTime"
    return result


def verify_topics(client, resources):
    changes = []
    for key, future in client.describe_configs(resources, request_timeout=15).items():
        current = future.result(timeout=18)
        expected = topic_config(key.name)
        if current["cleanup.policy"].value != expected["cleanup.policy"]:
            raise ValueError("Política de retención incorrecta")
        if TIMESTAMP_TYPE in expected and current[TIMESTAMP_TYPE].value != expected[TIMESTAMP_TYPE]:
            # Actualizar sólo esta propiedad de los tópicos preexistentes, sin recrearlos.
            change = ConfigResource(ResourceType.TOPIC, key.name)
            change.add_incremental_config(
                ConfigEntry(
                    TIMESTAMP_TYPE,
                    expected[TIMESTAMP_TYPE],
                    incremental_operation=AlterConfigOpType.SET,
                )
            )
            changes.append(change)
    if changes:
        for future in client.incremental_alter_configs(changes, request_timeout=15).values():
            future.result(timeout=18)
        for key, future in client.describe_configs(changes, request_timeout=15).items():
            if (
                future.result(timeout=18)[TIMESTAMP_TYPE].value
                != topic_config(key.name)[TIMESTAMP_TYPE]
            ):
                raise ValueError("Fecha del broker sin confirmar en " + key.name)


def wait_for_metadata(client, timeout=60):
    """El ACK de CreateTopics puede preceder a la propagación de los líderes."""
    deadline = time.monotonic() + timeout
    while True:
        metadata = client.list_topics(timeout=min(15, max(1, deadline - time.monotonic())))
        pending = []
        for name, count in TOPICS.items():
            topic = metadata.topics.get(name)
            if topic is None or topic.error or len(topic.partitions) < count:
                pending.append(name)
                continue
            if any(p.leader < 0 for p in topic.partitions.values()):
                pending.append(name)
        if not pending:
            return metadata
        if time.monotonic() >= deadline:
            raise TimeoutError("Topics sin metadatos estables: " + ", ".join(pending))
        time.sleep(1)


def topics(config):
    client = AdminClient(config)
    requests = [
        NewTopic(name, num_partitions=n, replication_factor=1, config=topic_config(name))
        for name, n in TOPICS.items()
    ]
    for future in client.create_topics(requests, request_timeout=35).values():
        try:
            future.result(timeout=40)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    metadata = wait_for_metadata(client)
    for name, n in TOPICS.items():
        partitions = metadata.topics[name].partitions
        if len(partitions) != n or any(len(p.replicas) != 1 for p in partitions.values()):
            raise ValueError("Particiones o RF fuera de contrato")
    resources = [ConfigResource(ResourceType.TOPIC, name) for name in TOPICS]
    verify_topics(client, resources)
    return metadata.cluster_id


def replica(client):
    try:
        config = client.admin.command("replSetGetConfig")["config"]
    except OperationFailure as err:
        if err.code != 94:
            raise
        config = {"_id": "rs0", "members": [{"_id": 0, "host": "mongo-source:27017"}]}
        client.admin.command("replSetInitiate", config)
    if config["_id"] != "rs0" or [m["host"] for m in config["members"]] != ["mongo-source:27017"]:
        raise ValueError("Identidad de réplica incompatible")
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        status = client.admin.command("hello")
        if status.get("setName") == "rs0" and status.get("isWritablePrimary"):
            return
        time.sleep(1)
    raise TimeoutError("rs0 sin PRIMARY")


def configure(client, credentials):
    replica(client)
    db = client[DB]
    grants = {}

    def normalize(rules):
        return {(tuple(sorted(p["resource"].items())), tuple(sorted(p["actions"]))) for p in rules}

    extra = ("fraud_investigations",)
    for name in COLLECTIONS + extra:
        options = {"changeStreamPreAndPostImages": {"enabled": True}}
        if name not in db.list_collection_names():
            db.create_collection(name, **options)
        elif not db[name].options().get("changeStreamPreAndPostImages", {}).get("enabled"):
            db.command("collMod", name, **options)
        db[name].create_index([("updated_at", 1), ("_id", 1)])
    for role, actions in {
        "seed": ["find", "insert", "update", "remove"],
        "poll": ["find"],
        "catalog": ["find", "listIndexes"],
        "cdc": ["find", "changeStream"],
    }.items():
        name = "source_" + role
        privileges = [
            {"resource": {"db": DB, "collection": collection}, "actions": actions}
            for collection in COLLECTIONS
        ]
        prior = list(privileges)
        if role in ("seed", "poll"):
            privileges.extend(
                {"resource": {"db": DB, "collection": collection}, "actions": actions}
                for collection in extra
            )
        if role in ("catalog", "cdc"):
            privileges.append(
                {"resource": {"db": DB, "collection": ""}, "actions": ["listCollections"]}
            )
        # Debezium abre el Change Stream sobre la base, no sobre una colección.
        # Sólo se permite la transición desde los permisos exactos de la v1.
        legacy = privileges
        if role == "cdc":
            privileges = [
                {
                    "resource": {"db": DB, "collection": ""},
                    "actions": ["changeStream", "find", "listCollections"],
                }
            ]
        if not db.command("rolesInfo", name)["roles"]:
            db.command("createRole", name, privileges=privileges, roles=[])
        else:
            actual = db.command("rolesInfo", name, showPrivileges=True)["roles"][0]

            if not actual["roles"] and (
                (role == "cdc" and normalize(actual["privileges"]) == normalize(legacy))
                or (
                    role in ("seed", "poll") and normalize(actual["privileges"]) == normalize(prior)
                )
            ):
                db.command("updateRole", name, privileges=privileges, roles=[])
            elif actual["roles"] or normalize(actual["privileges"]) != normalize(privileges):
                raise ValueError("Permisos del rol de Mongo divergentes")
        users = db.command("usersInfo", name)["users"]
        if not users:
            db.command("createUser", name, pwd=credentials[role], roles=[name])
        elif users[0]["roles"] != [{"role": name, "db": DB}]:
            raise ValueError("Roles de usuario de Mongo divergentes")
        effective = db.command("rolesInfo", name, showPrivileges=True)["roles"][0]
        account = db.command("usersInfo", name)["users"][0]
        if (
            account["roles"] != [{"role": name, "db": DB}]
            or effective["roles"]
            or normalize(effective["privileges"]) != normalize(privileges)
        ):
            raise ValueError("Asignación de MongoDB sin confirmar")
        grants[name] = {
            p["resource"]["collection"] or "*": sorted(p["actions"])
            for p in effective["privileges"]
        }
    images = {
        key: db[key].options().get("changeStreamPreAndPostImages", {}).get("enabled")
        for key in COLLECTIONS
    }
    if not all(value is True for value in images.values()):
        raise ValueError("Faltan imágenes previas o posteriores de MongoDB")
    return dict(
        roles=grants,
        images=images,
        empty={k: db[k].find_one({}, {"_id": 1}) is None for k in COLLECTIONS},
    )
