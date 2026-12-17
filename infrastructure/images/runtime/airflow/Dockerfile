FROM edep-airflow-base:3.4.1
COPY artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl artifacts/wheels/axiz_pipelines-0.1.0-py3-none-any.whl /tmp/business/
RUN python -m pip install --no-index --no-deps /tmp/business/*.whl && python -m pip check
COPY pipelines/dags/ /opt/airflow/dags/
COPY pipelines/config/alert_policies.yaml pipelines/config/processing_registry.yaml /opt/edep/pipelines-config/
COPY infrastructure/config/airflow/ /opt/edep/config/airflow/
COPY infrastructure/config/sftp/ingestion.yaml /opt/edep/config/sftp/
COPY infrastructure/init/airflow*.sh /opt/edep/init/
ENV AIRFLOW_CONFIG=/opt/edep/config/airflow/airflow.cfg CONNECTION_CHECK_MAX_COUNT=0
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/entrypoint", "bash", "/opt/edep/init/airflow.sh"]
