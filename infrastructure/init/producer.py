"""Publicación controlada de eventos de replay con presupuesto por ejecución."""

import os
import signal
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from uuid import uuid4

from confluent_kafka import Producer
from pe.axiz.simulators.generator.baseline import Baseline, encode

from infrastructure.init.runtime import flush_pending, kafka


def main():
    stop = Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    producer = Producer(
        {**kafka("producer"), "enable.idempotence": True, "message.timeout.ms": 25000}
    )
    pulse = Path("/tmp/producer.live")
    run = uuid4().hex
    budget = int(os.getenv("EVENT_BUDGET", "360"))
    interval = float(os.getenv("EVENT_INTERVAL_SECONDS", "10"))
    if not 0 <= budget <= 10000 or not 0.1 <= interval <= 30:
        raise ValueError("Presupuesto de eventos no válido")
    delivered = 0
    failures = []
    for _, payment in Baseline().events():
        if delivered >= budget or stop.is_set():
            break
        if payment is None:
            continue
        event = {
            **payment,
            "run_id": run,
            "event_id": f"{run}-{delivered}",
            "event_time": datetime.now(UTC).isoformat(),
            "schema_version": 1,
        }
        producer.produce(
            "payments.replay.v1",
            key=payment["transaction_id"],
            value=encode(event),
            on_delivery=lambda err, _msg: failures.append(err.code()) if err else None,
        )
        if not flush_pending(producer) or failures:
            raise RuntimeError("Kafka sin confirmación")
        pulse.touch()
        delivered += 1
        stop.wait(interval)
    print("Eventos publicados", delivered)
    if not os.getenv("FINITE"):
        while not stop.wait(10):
            pulse.touch()


if __name__ == "__main__":
    main()
