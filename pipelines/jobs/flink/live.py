"""Jobs operacionales F01. Sin modelo aprobado no se emiten scores ni alertas."""

import argparse
import bisect
import gzip
import hashlib
import json
import struct
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.externalized_checkpoint_retention import ExternalizedCheckpointRetention
from pyflink.datastream.functions import KeyedCoProcessFunction, KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig, ValueStateDescriptor
from pyflink.datastream.time_domain import TimeDomain

SECURITY = {
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "PLAIN",
    "isolation.level": "read_committed",
}


def identity(*parts):
    return hashlib.sha256(
        json.dumps(parts, separators=(",", ":"), sort_keys=True).encode()
    ).hexdigest()


def timestamp(event):
    instant = datetime.fromisoformat(event["occurred_at"])
    if instant.tzinfo is None:
        raise ValueError("Marca temporal sin zona")
    return int(instant.timestamp() * 1000)


class AssignTime(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return timestamp(json.loads(value))


def state(context, name):
    descriptor = ValueStateDescriptor(name, Types.STRING())
    descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(48)).build())
    return context.get_state(descriptor)


def seen(context):
    descriptor = MapStateDescriptor("event-ids", Types.STRING(), Types.BOOLEAN())
    descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.hours(48)).build())
    return context.get_map_state(descriptor)


def encode(event, job, generation, topic, **details):
    envelope = {
        k: event.get(k)
        for k in (
            "event_id",
            "authorization_id",
            "transaction_id",
            "merchant_id",
            "currency",
            "occurred_at",
            "event_time",
            "scenario_id",
            "available_at",
            "event_type",
            "source_topic",
            "source_partition",
            "source_offset",
        )
    }
    envelope.update(details)
    envelope.update(
        schema_version=1,
        processing_engine="FLINK",
        processing_mode="REALTIME",
        job=job,
        generation=generation,
        output_topic=topic,
        emitted_at=datetime.now(UTC).isoformat(),
    )
    return json.dumps(envelope, separators=(",", ":"), sort_keys=True)


def calibrated(model, vector):
    inputs = struct.unpack(f"<{len(vector)}f", struct.pack(f"<{len(vector)}f", *vector))
    total = 0.0
    for tree in model["trees"]:
        node = tree[0]
        while len(node) > 1:
            column, threshold, left, right = node
            node = tree[left if inputs[column] <= threshold else right]
        total += node[0]
    score = total / len(model["trees"])
    xs, ys = model["calibration"]
    i = bisect.bisect_right(xs, score)
    if i == 0:
        return ys[0]
    if i == len(xs):
        return ys[-1]
    slope = (ys[i] - ys[i - 1]) / (xs[i] - xs[i - 1])
    return ys[i - 1] + slope * (score - xs[i - 1])


def prediction(event, release):
    name = "transaction_fraud_detection"
    key = event["transaction_id"]
    when = event["occurred_at"]
    base = dict(
        model_id=name, decision_at=when, inference_channel="REALTIME", revision=1, score=None
    )
    if not release:
        return dict(
            base,
            prediction_id=identity(name, key, when),
            model_version=None,
            artifact_sha256=None,
            decision="PENDING_MODEL",
            reason_code="NO_APPROVED_RELEASE",
        )
    instant = datetime.fromisoformat(when).astimezone(UTC)
    base.update({k: v for k, v in release.items() if k not in ("model", "features")})
    scenario = event.get("scenario_id") or "baseline"
    base.update(
        scenario_id=scenario,
        prediction_id=identity(
            "v1",
            scenario,
            "REALTIME",
            "transaction",
            key,
            instant.isoformat(),
            name,
            base["model_version"],
            base["feature_contract"],
        ),
    )
    ref = release["features"].get(key)
    if (
        not ref
        or scenario != "baseline"
        or ref["day"] != instant.astimezone(ZoneInfo("America/Lima")).date().isoformat()
    ):
        return dict(base, decision="NOT_EVALUABLE", reason_code="MISSING_REFERENCE")
    if any(
        datetime.fromisoformat(ref[k]) > instant for k in ("available_at", "feature_event_time")
    ):
        return dict(base, decision="NOT_EVALUABLE", reason_code="FUTURE_REFERENCE")
    score = calibrated(release["model"], ref["vector"])
    base.update({k: ref[k] for k in ("feature_hash", "feature_event_time", "available_at")})
    base.update(
        score=score,
        decision="REVIEW" if score >= base["threshold"] else "PASS",
        reason_code="APPROVED_MODEL",
    )
    return base


class Risk(KeyedProcessFunction):
    def __init__(self, generation, payload=None, sha=None):
        self.generation = generation
        self.payload = payload
        self.sha = sha

    def open(self, ctx):
        self.release = None
        if self.payload is not None:
            if hashlib.sha256(self.payload).hexdigest() != self.sha:
                raise ValueError("Versión de inferencia alterada")
            self.release = json.loads(gzip.decompress(self.payload))
        self.recent = state(ctx, "velocity")
        self.seen = seen(ctx)

    def process_element(self, value, ctx):
        event = json.loads(value)
        if self.seen.contains(event["event_id"]):
            return
        self.seen.put(event["event_id"], True)
        instant = timestamp(event)
        history = json.loads(self.recent.value() or "[]")
        history = [t for t in history if t >= instant - 300000]
        velocity = sum(t <= instant for t in history) + 1
        history.append(instant)
        self.recent.update(json.dumps(sorted(history)[-2048:]))
        yield encode(
            event,
            "fraud_risk_live",
            self.generation,
            "risk.velocity.v1",
            window_seconds=300,
            count=velocity,
            revision=1,
            signal_id=identity("velocity", event["event_id"]),
        )
        result = prediction(event, self.release)
        yield encode(event, "fraud_risk_live", self.generation, "risk.predictions.v1", **result)
        if result["decision"] == "REVIEW":
            yield encode(
                event,
                "fraud_risk_live",
                self.generation,
                "risk.alerts.v1",
                signal_id=identity("alert", event["event_id"]),
                **result,
            )


class Correlate(KeyedCoProcessFunction):
    def __init__(self, generation):
        self.generation = generation

    def open(self, ctx):
        self.info = state(ctx, "pair")
        self.seen = seen(ctx)

    def process_element1(self, value, ctx):
        yield from self.consume("payment", value, ctx)

    def process_element2(self, value, ctx):
        yield from self.consume("authorization", value, ctx)

    def consume(self, side, value, ctx):
        event = json.loads(value)
        if self.seen.contains(event["event_id"]):
            return
        self.seen.put(event["event_id"], True)
        pair = json.loads(self.info.value() or "{}")
        prior = pair.get(side)
        pair[side] = event
        payment = pair.get("payment")
        auth = pair.get("authorization")
        if prior and prior != event and prior["source_version"] >= event["source_version"]:
            status = "CONFLICT"
            pair[side] = prior
        elif payment and payment["status"] == "FAILED":
            status = "NOT_EVALUABLE"
        elif payment and payment["status"] == "REVERSED":
            status = "REVERSED"
        elif payment and auth:
            if (
                auth["status"] != "APPROVED"
                or auth["currency"] != payment["currency"]
                or Decimal(auth["amount"]) != Decimal(payment["amount"])
            ):
                status = "CONFLICT"
            else:
                status = "LATE_MATCH" if pair.get("status") == "TIMEOUT" else "MATCHED"
        elif auth and auth["status"] != "APPROVED":
            status = "NOT_EVALUABLE"
        else:
            status = "WAITING"
            ctx.timer_service().register_event_time_timer(timestamp(event) + 300000)
            ctx.timer_service().register_processing_time_timer(
                ctx.timer_service().current_processing_time() + 600000
            )
        yield self.update(pair, status)

    def on_timer(self, timestamp, ctx):
        pair = json.loads(self.info.value() or "{}")
        if pair.get("status") in ("WAITING", "INACTIVE"):
            if ctx.time_domain() == TimeDomain.EVENT_TIME:
                yield self.update(pair, "TIMEOUT")
            elif pair.get("status") == "WAITING":
                yield self.update(pair, "INACTIVE")

    def update(self, pair, status):
        event = pair.get("payment") or pair["authorization"]
        pair["status"] = status
        pair["revision"] = pair.get("revision", 0) + 1
        self.info.update(json.dumps(pair))
        return encode(
            event,
            "payment_correlation_live",
            self.generation,
            "risk.correlations.v1",
            correlation_id=identity("pair", event["authorization_id"]),
            revision=pair["revision"],
            status=status,
        )


WINDOW_MS = 300000


def metric_key(value):
    event = json.loads(value)
    return identity(event["merchant_id"], event["currency"], timestamp(event) // WINDOW_MS)


class MerchantKpi(KeyedProcessFunction):
    def __init__(self, generation):
        self.generation = generation

    def open(self, ctx):
        self.summary = state(ctx, "metrics")
        self.seen = seen(ctx)

    def process_element(self, value, ctx):
        event = json.loads(value)
        if event["status"] != "CAPTURED" or self.seen.contains(event["event_id"]):
            return
        self.seen.put(event["event_id"], True)
        start = timestamp(event) // WINDOW_MS * WINDOW_MS
        end = start + WINDOW_MS
        item = json.loads(self.summary.value() or "{}")
        item.update(
            metric_window_key=metric_key(value),
            count=item.get("count", 0) + 1,
            amount=str(Decimal(item.get("amount", "0")) + Decimal(event["amount"])),
            window_start=datetime.fromtimestamp(start / 1000, UTC).isoformat(),
            window_end=datetime.fromtimestamp(end / 1000, UTC).isoformat(),
            event=event,
        )
        if ctx.timer_service().current_watermark() >= end:
            yield self.update(item, ctx, "CORRECTED")
        else:
            ctx.timer_service().register_event_time_timer(end)
            yield self.update(item, ctx, "PROVISIONAL")

    def on_timer(self, timestamp, ctx):
        if self.summary.value():
            yield self.update(json.loads(self.summary.value()), ctx, "FINAL")

    def update(self, item, ctx, status):
        item.update(
            status=status,
            revision=item.get("revision", 0) + 1,
            watermark=ctx.timer_service().current_watermark(),
        )
        self.summary.update(json.dumps(item))
        event = item.pop("event")
        return encode(
            event, "payment_correlation_live", self.generation, "risk.kpis.provisional.v1", **item
        )


def source(env, topic, job):
    builder = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:9092")
        .set_topics(topic)
        .set_group_id(f"edep-{job}-{topic}")
        .set_properties(SECURITY)
    )
    data = (
        builder.set_starting_offsets(
            KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST)
        )
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    wm = (
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(20))
        .with_idleness(Duration.of_seconds(60))
        .with_timestamp_assigner(AssignTime())
    )
    return (
        env.from_source(data, WatermarkStrategy.no_watermarks(), topic)
        .uid("source-" + topic)
        .assign_timestamps_and_watermarks(wm)
    )


def sink():
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic_selector(lambda row: json.loads(row)["output_topic"])
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    return (
        KafkaSink.builder()
        .set_bootstrap_servers("kafka:9092")
        .set_property("security.protocol", "SASL_PLAINTEXT")
        .set_property("sasl.mechanism", "PLAIN")
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .set_record_serializer(serializer)
        .build()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--job", choices=("fraud_risk_live", "payment_correlation_live"), required=True
    )
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--sha256")
    opts = parser.parse_args()
    payload = opts.bundle.read_bytes() if opts.bundle else None
    if payload is not None and (
        opts.job != "fraud_risk_live"
        or not payload
        or hashlib.sha256(payload).hexdigest() != opts.sha256
    ):
        parser.error("Artefacto de inferencia inválido")
    if opts.generation < 1:
        parser.error("Generación no válida")
    config = Configuration()
    config.set_string(
        "execution.checkpointing.dir",
        f"s3://artifacts/checkpoints/flink/{opts.job}/{opts.generation}",
    )
    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_max_parallelism(128)
    env.get_checkpoint_config().set_externalized_checkpoint_retention(
        ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION
    )
    env.get_checkpoint_config().set_max_concurrent_checkpoints(1)
    env.set_parallelism(1)
    env.enable_checkpointing(10000)
    env.get_checkpoint_config().set_checkpoint_timeout(120000)
    job = opts.job
    payments = source(env, "payments.events.v1", job)
    if job == "fraud_risk_live":
        events = payments.key_by(
            lambda value: json.loads(value)["card_id"], key_type=Types.STRING()
        ).process(Risk(opts.generation, payload, opts.sha256), output_type=Types.STRING())
    else:
        auth = source(env, "authorizations.events.v1", job)

        def key(value):
            return json.loads(value)["authorization_id"]

        events = (
            payments.connect(auth)
            .key_by(key, key, key_type=Types.STRING())
            .process(Correlate(opts.generation), output_type=Types.STRING())
        )
    events.uid(job)
    if job == "payment_correlation_live":
        metrics = (
            payments.key_by(metric_key, key_type=Types.STRING())
            .process(MerchantKpi(opts.generation), output_type=Types.STRING())
            .uid("merchant-kpi")
        )
        events = events.union(metrics)
    events.sink_to(sink()).uid("kafka-" + job)
    env.execute(f"{job}-g{opts.generation}")


if __name__ == "__main__":
    main()
