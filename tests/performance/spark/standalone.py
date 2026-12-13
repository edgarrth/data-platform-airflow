"""Ejecuta dos particiones simultáneas y comprueba la procedencia de cada resultado."""

import json
import platform
import socket

from pyspark import BarrierTaskContext
from pyspark.sql import SparkSession


def aggregate(records):
    """Se ejecuta en cada proceso Python remoto, sincronizando ambos ejecutores."""
    ctx = BarrierTaskContext.get()
    ctx.barrier()
    count = total = 0
    for value in records:
        count += 1
        total += value
    yield {
        "partition": ctx.partitionId(),
        "host": socket.gethostname(),
        "python": platform.python_version(),
        "count": count,
        "sum": total,
    }


def main():
    spark = SparkSession.builder.appName("edep-g0-workers").getOrCreate()
    try:
        sc = spark.sparkContext
        sc.setLogLevel("ERROR")
        if sc.master != "spark://spark-master:7077" or spark.version != "4.1.4":
            raise ValueError("El driver no se conectó a Spark Standalone 4.1.4")
        rows = sc.parallelize(range(1, 10001), 2).barrier().mapPartitions(aggregate).collect()
        if {r["host"] for r in rows} != {"spark-worker-1", "spark-worker-2"}:
            raise ValueError("Se requieren dos ejecutores en hosts distintos")
        if any(r["python"] != platform.python_version() or r["count"] != 5000 for r in rows):
            raise ValueError("Versiones o cardinalidades divergentes")
        if sorted((r["partition"], r["sum"]) for r in rows) != [(0, 12502500), (1, 37502500)]:
            raise ValueError("Los resultados por partición no cuadran")
        print(
            json.dumps(
                {
                    "application_id": sc.applicationId,
                    "executors": rows,
                    "spark": spark.version,
                    "driver_python": platform.python_version(),
                    "master": sc.master,
                }
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
