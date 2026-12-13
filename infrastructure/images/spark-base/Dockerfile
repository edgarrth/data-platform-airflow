FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu@sha256:c67c7b23fc68fad1d7fd175fa22680722635feccea68dec97afb9f3ff9deeda5 AS engine
FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark PYSPARK_PYTHON=/usr/local/bin/python3 \
    SPARK_WORKER_DIR=/var/lib/spark/work SPARK_LOCAL_DIRS=/var/lib/spark/local \
    SPARK_DAEMON_MEMORY=512m
COPY --from=engine /opt/java/openjdk /opt/java/openjdk
COPY --from=engine /opt/spark /opt/spark
RUN groupadd -g 185 spark && useradd -u 185 -g 185 -m spark \
    && mkdir -p /var/lib/spark/work /var/lib/spark/local && chown -R spark:spark /var/lib/spark
USER spark
WORKDIR /var/lib/spark
ENTRYPOINT ["/opt/spark/bin/spark-class"]
