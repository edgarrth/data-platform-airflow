"""Ensayo de lectura y escritura en Kafka. La identidad del ensayo y los tópicos pertenecen al broker desechable."""

import json
import sys
import time
from pathlib import Path

from pyflink.common import Configuration, Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor


class Timestamp(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return json.loads(value)["virtual_ms"]


def group(value):
    row = json.loads(value)
    return f"{row['run']}:{row['currency']}:{row['virtual_ms'] // 60000}"


class Totals(KeyedProcessFunction):
    def open(self, context):
        self.events = context.get_map_state(
            MapStateDescriptor("amounts", Types.STRING(), Types.LONG())
        )
        self.count = context.get_state(ValueStateDescriptor("count", Types.LONG()))
        self.total = context.get_state(ValueStateDescriptor("total", Types.LONG()))

    def process_element(self, value, ctx):
        row = json.loads(value)
        start = row["virtual_ms"] // 60000 * 60000
        if start + 60000 <= ctx.timer_service().current_watermark():
            return
        key = row["event_id"]
        if self.events.contains(key):
            if self.events.get(key) != row["cents"]:
                raise ValueError("Conflicto de evento")
            return
        ctx.timer_service().register_event_time_timer(start + 60000)
        self.events.put(key, row["cents"])
        self.count.update((self.count.value() or 0) + 1)
        self.total.update((self.total.value() or 0) + row["cents"])
        yield json.dumps(
            dict(
                run=row["run"],
                event_id=row["currency"],
                currency=row["currency"],
                start_ms=start,
                count=self.count.value(),
                total=self.total.value(),
            )
        )

    def on_timer(self, timestamp, ctx):
        self.events.clear()
        self.count.clear()
        self.total.clear()


def transform(value):
    row = json.loads(value)
    return json.dumps(
        dict(
            run=row["run"],
            event_id=row["event_id"],
            scaled=row["cents"] * 2,
            currency=row["currency"],
        )
    )


def main(port, root):
    host = "127.0.0.1:" + str(int(port))
    cfg = Configuration()
    cfg.set_string("execution.checkpointing.dir", (root / "checkpoint").as_uri())
    cfg.set_string("rest.bind-address", "127.0.0.1")
    cfg.set_string("rest.bind-port", "0")
    cfg.set_string("taskmanager.numberOfTaskSlots", "2")
    cfg.set_string("python.execution-mode", "thread")
    env = StreamExecutionEnvironment.get_execution_environment(cfg)
    env.set_parallelism(1)
    env.add_jars(Path("artifacts/jars/flink-sql-connector-kafka-5.1.0-2.3.jar").resolve().as_uri())
    env.enable_checkpointing(15000)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(host)
        .set_topics("stream.benchmark.input.v1")
        .set_group_id(root.name)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic("stream.benchmark.output.v1")
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(host)
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .set_record_serializer(serializer)
        .build()
    )
    data = env.from_source(source, WatermarkStrategy.no_watermarks(), "benchmark-input")
    if root.name.startswith("flink_stateful-"):
        watermark = WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(20)
        ).with_timestamp_assigner(Timestamp())
        result = (
            data.assign_timestamps_and_watermarks(watermark)
            .key_by(group, key_type=Types.STRING())
            .process(Totals(), output_type=Types.STRING())
        )
    else:
        result = data.map(transform, output_type=Types.STRING())
    result.sink_to(sink)
    (root / "plan.json").write_text(env.get_execution_plan())
    client = env.execute_async("edep-benchmark")
    (root / "ready").write_text(str(client.get_job_id()))
    deadline = time.monotonic() + 150
    try:
        while not (root / "finish").exists() or not any((root / "checkpoint").rglob("_metadata")):
            if time.monotonic() > deadline or str(client.get_job_status().result()).endswith(
                ("FAILED", "CANCELED")
            ):
                raise RuntimeError("Flink no pudo completar el ensayo")
            time.sleep(0.25)
    finally:
        client.cancel().result()


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]))
