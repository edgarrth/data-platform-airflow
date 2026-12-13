FROM edep-spark-base:4.1.4 AS engine
FROM edep-g0-airflow:3.4.1
COPY --from=engine /opt/java/openjdk /opt/java/openjdk
COPY --from=engine /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark
