FROM apache/airflow:3.4.1-python3.12@sha256:b988b8debfe3aa993395fb5d276547e50c0e4dd38f53ecac457cb38586b8e3e7
COPY artifacts/wheels/axiz_data_engineering-0.1.0-py3-none-any.whl /tmp/sdk/
RUN python -m pip install --no-index --no-deps /tmp/sdk/*.whl && python -m pip check
COPY infrastructure/config/airflow/ /opt/edep/config/airflow/
COPY infrastructure/init/airflow-pools.sh /opt/edep/init/
COPY tests/performance/airflow/*.py /opt/airflow/dags/
COPY tests/performance/spark/standalone.py /opt/edep/jobs/
COPY tests/integration/g0/runtime.sh /opt/edep/
ENV AIRFLOW_CONFIG=/opt/edep/config/airflow/airflow.cfg
ENTRYPOINT ["/usr/bin/dumb-init", "--", "/bin/bash", "/opt/edep/runtime.sh"]
