FROM edep-g0-airflow:3.4.1
COPY artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl artifacts/wheels/axiz_pipelines-0.1.0-py3-none-any.whl /tmp/business/
RUN python -m pip install --no-index --no-deps --force-reinstall /tmp/business/*.whl && python -m pip check
COPY pipelines/dags/ingestion/*.py /opt/airflow/dags/
COPY tests/integration/rest/runtime.sh /opt/edep/rest.sh
COPY infrastructure/config/sftp/ingestion.yaml /opt/edep/config/sftp/
COPY artifacts/crypto-deps/ /home/airflow/.local/lib/python3.12/site-packages/
RUN python -c "from tink import aead, streaming_aead; aead.register(); streaming_aead.register()" && python -m pip check
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/opt/edep/rest.sh"]
