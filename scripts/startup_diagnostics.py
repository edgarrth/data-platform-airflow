"""Traza de arranque sin copiar mensajes, argumentos o valores sensibles."""

import re
from pathlib import Path

from infrastructure.init.prometheus import TARGETS

CONTAINER = re.compile(r"^[a-z][a-z0-9-]+-\d+\s+\|\s*")
FRAME = re.compile(r'^\s*File "[^"\r\n]*/([A-Za-z0-9_.-]+\.py)", line (\d+), in ([A-Za-z0-9_<>]+)$')
EXCEPTION = re.compile(
    r'^\s*(?:Caused by: |Exception in thread "[\w -]+" )?((?:[a-z_][A-Za-z0-9_]*\.)*'
    r"[A-Z][A-Za-z0-9_]*(?:Error|Exception|Warning|Violation))(?=\s*:|\s*$)"
)
STARTUP = re.compile(r"^([a-z0-9-]+) (arrancando|iniciado|completado|terminado)(?: (-?\d{1,3}))?$")
SPARK_PHASE = re.compile(r"^spark-streaming (dependencias|sesion|entrada-kafka|consulta) lista$")
SPARK_ERROR = re.compile(r"^\d{2}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} ERROR ([\w.$]+):")
PROMETHEUS = re.compile(
    r"^prometheus-target ([a-z0-9:-]+) "
    r"(UP|UNAUTHORIZED|FORBIDDEN|TIMEOUT|CONNECTION_REFUSED|DNS|SCRAPE_FAILED|NO_SAMPLE|MISSING|DUPLICATE|UNEXPECTED)$"
)
SCRAPE_TARGETS = {instance for _, instance in TARGETS} | {"unexpected"}


def inspect(work: Path):
    paths = [
        work / "supervisor.log",
        work / "runtime.log",
        *sorted((work / "artifacts/host").glob("*.log")),
    ]
    traces = {}
    for path in paths:
        if not path.is_file():
            continue
        with path.open("rb") as handle:
            handle.seek(max(path.stat().st_size - 65536, 0))
            tail = handle.read(65536).decode("utf-8", errors="replace")
        markers = []
        for text in tail.splitlines():
            line = CONTAINER.sub("", text, count=1)
            if match := FRAME.fullmatch(line):
                markers.append(dict(file=match[1], line=int(match[2]), function=match[3]))
            elif match := EXCEPTION.match(line):
                markers.append(dict(exception=match[1].split(".")[-1]))
            elif path.name == "supervisor.log" and (match := STARTUP.fullmatch(line)):
                marker = dict(process=match[1], status=match[2])
                if match[3] is not None:
                    marker["exit_code"] = int(match[3])
                markers.append(marker)
            elif path.name == "spark-streaming.log" and (match := SPARK_PHASE.fullmatch(line)):
                markers.append(dict(spark_phase=match[1]))
            elif path.name == "spark-streaming.log" and (match := SPARK_ERROR.match(line)):
                markers.append(dict(spark_logger=match[1]))
            elif (match := PROMETHEUS.fullmatch(line)) and match[1] in SCRAPE_TARGETS:
                markers.append(dict(prometheus_target=match[1], condition=match[2]))
        if markers:
            traces[path.name] = markers[-80:]
    return traces
