FROM apache/kafka:4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f
ADD artifacts/connect/debezium-connector-mongodb-3.7.1.Final-plugin.tar.gz /opt/connectors/
ADD artifacts/connect/debezium-connector-postgres-3.7.1.Final-plugin.tar.gz /opt/connectors/
COPY infrastructure/config/cdc/worker.properties /opt/connect.properties
ENTRYPOINT ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]
