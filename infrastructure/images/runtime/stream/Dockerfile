FROM edep-spark-base:4.1.4
USER root
ARG RUNTIME_UID=1000
RUN useradd -u "$RUNTIME_UID" -m edep
RUN mkdir -p /var/lib/spark/checkpoints && chmod 1777 /var/lib/spark/checkpoints /var/lib/spark/local
COPY artifacts/jars/*kafka*.jar artifacts/jars/commons-pool2-*.jar /opt/spark/jars/
COPY artifacts/platform-deps/ /usr/local/lib/python3.12/site-packages/
COPY infrastructure/init/runtime.py infrastructure/init/events.py /opt/edep/infrastructure/init/
COPY infrastructure/init/streaming.py /opt/edep/streaming.py
COPY scripts/lakehouse/catalog.py /opt/edep/scripts/lakehouse/
COPY pipelines/src/pe/axiz/pipelines/jobs/python/bronze_paths.py /opt/edep/pe/axiz/pipelines/jobs/python/bronze_paths.py
COPY pipelines/src/pe/axiz/pipelines/jobs/python/streaming/signals.py pipelines/src/pe/axiz/pipelines/jobs/python/streaming/window_policy.py /opt/edep/pe/axiz/pipelines/jobs/python/streaming/
COPY pipelines/config/processing_registry.yaml /opt/edep/pipelines-config/
ENV PYTHONPATH=/opt/edep HOME=/tmp
USER 185
ENTRYPOINT ["/opt/spark/bin/spark-submit", "--master", "local[1]", "--driver-memory", "640m", "--conf", "spark.sql.shuffle.partitions=1", "--conf", "spark.ui.enabled=false", "--conf", "spark.redaction.regex=(?i)secret|password|token|access[.]?key|jaas", "/opt/edep/streaming.py"]
