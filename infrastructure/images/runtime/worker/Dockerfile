FROM edep-flink:2.3.1 AS realtime
FROM edep-spark-base:4.1.4 AS engine
FROM edep-airflow
COPY artifacts/excel-deps/ /home/airflow/.local/lib/python3.12/site-packages/
COPY artifacts/platform-deps/bson/ /home/airflow/.local/lib/python3.12/site-packages/bson/
COPY artifacts/platform-deps/pymongo/ /home/airflow/.local/lib/python3.12/site-packages/pymongo/
COPY artifacts/platform-deps/gridfs/ /home/airflow/.local/lib/python3.12/site-packages/gridfs/
COPY artifacts/platform-deps/pymongo-*.dist-info/ /home/airflow/.local/lib/python3.12/site-packages/pymongo-4.20.3.dist-info/
RUN python -c "from pymongo import MongoClient" && python -m pip check
COPY --link --from=engine /opt/java/openjdk /opt/java/openjdk
COPY --link --from=engine /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark
COPY --link --from=realtime /opt/flink /opt/flink
COPY --link --from=realtime /usr/local/lib/python3.12/site-packages/ /opt/flink-client/lib/python3.12/site-packages/
COPY pipelines/jobs/flink/live.py /opt/edep/jobs/flink/live.py
USER root
RUN python -m venv --without-pip /opt/flink-client && /opt/flink-client/bin/python -I -c "import pyflink,apache_beam" \
    && chgrp -R 0 /opt/flink && chmod -R g+rX /opt/flink \
    && mkdir -p /opt/flink/log && chgrp 0 /opt/flink/log && chmod 0770 /opt/flink/log
USER airflow
RUN test -x /opt/flink/bin/flink && test -r /opt/flink/conf/config.yaml \
    && /opt/flink/bin/flink --version
COPY --link artifacts/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /opt/edep/iceberg-spark.jar
COPY --link artifacts/jars/iceberg-aws-bundle-1.12.0.jar /opt/edep/iceberg-aws.jar
COPY --link artifacts/jars/openlineage-spark_2.13-1.55.0.jar artifacts/jars/kafka-clients-3.9.1.jar /opt/edep/lineage/
COPY pipelines/jobs/spark/driver.py /opt/edep/jobs/spark/driver.py
COPY pipelines/quality/ /opt/edep/quality/
COPY --link artifacts/duckdb-deps/ /home/airflow/.local/lib/python3.12/site-packages/
COPY artifacts/semantic-deps/ /home/airflow/.local/lib/python3.12/site-packages/

COPY --link artifacts/lab-deps/ /opt/edep/lab-deps/
COPY --link artifacts/duckdb/ /opt/edep/extensions/
COPY --link artifacts/jars/delta-*.jar artifacts/jars/hadoop-aws-*.jar artifacts/jars/bundle-*.jar /opt/edep/delta/
COPY --link artifacts/ml-deps/ /opt/edep/ml-deps/
COPY ml/config/ /opt/edep/ml/config/
COPY ml/contracts/ /opt/edep/ml/contracts/
