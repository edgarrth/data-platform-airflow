"""Cadencias acotadas para el recorrido aislado de las mallas."""

import os


def enabled():
    return os.getenv("DEMO_SCHEDULES", "false").lower() == "true"


def cron(normal, accelerated):
    return accelerated if enabled() else normal
