FROM apache/airflow:3.4.1-python3.12@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7
COPY artifacts/airflow-deps/ /home/airflow/.local/lib/python3.12/site-packages/
COPY artifacts/crypto-deps/ /home/airflow/.local/lib/python3.12/site-packages/
COPY artifacts/watcher/ /home/airflow/.local/lib/python3.12/site-packages/
RUN python -m pip check && python -c 'from airflow.providers.openlineage.plugins.adapter import OpenLineageAdapter; from openlineage.client.transport.kafka import KafkaTransport; from tink import aead, streaming_aead; aead.register(); streaming_aead.register()'
