FROM python:3.12.16-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64
COPY artifacts/platform-deps/ /usr/local/lib/python3.12/site-packages/
COPY artifacts/excel-deps/ /usr/local/lib/python3.12/site-packages/
COPY artifacts/wheels/axiz_*-0.1.0-py3-none-any.whl /tmp/business/
RUN python -m pip install --no-index --no-deps /tmp/business/*.whl && python -m pip check
WORKDIR /opt/edep
COPY infrastructure/init/ infrastructure/init/
COPY infrastructure/config/cdc/ infrastructure/config/cdc/
COPY infrastructure/config/grafana/dashboards/ infrastructure/config/grafana/dashboards/
COPY scripts/approve_model.py scripts/approve_model.py
COPY scripts/approve_prediction.py scripts/approve_prediction.py
COPY scripts/authorize_delivery.py scripts/authorize_delivery.py
COPY scripts/lakehouse/catalog.py scripts/lakehouse/catalog.py
USER 1000:1000
ENTRYPOINT ["python", "-Bu", "-m"]
