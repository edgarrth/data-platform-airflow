FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64 AS python
FROM flink:2.3.1-scala_2.12-java17@sha256:e8682efa4e1a27bc5ede22867656d7837c364b08d52fc89962ce92892c7b181a
USER root
COPY --from=python /usr/local/ /usr/local/
ENV LD_LIBRARY_PATH=/usr/local/lib PYFLINK_CLIENT_EXECUTABLE=/usr/local/bin/python3 PYFLINK_PYTHON=/usr/local/bin/python3
COPY artifacts/flink-deps/ /usr/local/lib/python3.12/site-packages/
COPY artifacts/jars/flink-sql-connector-kafka-5.1.0-2.3.jar /opt/flink/lib/
COPY artifacts/jars/zstd-jni-1.5.7-6.jar /opt/flink/lib/
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop /opt/flink/state \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/ \
    && chown flink:flink /opt/flink/state \
    && chmod -R a+rX,go-w /usr/local/lib/python3.12/site-packages/
USER flink
RUN python3 -c 'from pyflink.datastream import StreamExecutionEnvironment; import ssl,ctypes'
