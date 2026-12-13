"""Etiquetas del catálogo sin llamadas externas al importar un DAG."""

import os

from ._dag_registry import TAGS


def tags(code):
    values = list(TAGS[code])
    if code in {"P01", "P02", "P03"}:
        policy = os.getenv("SFTP_ROUTE_POLICY", "hybrid")
        values.remove("trigger:asset-or-cron")
        if policy in {"event", "hybrid"}:
            values.extend(["trigger:asset", "capture:sftp-event"])
        if policy in {"scheduled", "hybrid"}:
            values.extend(["trigger:cron", "capture:sftp-cron"])
        if policy == "hybrid":
            values.append("trigger:asset-or-cron")
    return values
