.DEFAULT_GOAL := check
PYTHON ?= $(if $(wildcard .venv/bin/python),.venv/bin/python,python3)
ML_PYTHON ?= $(PYTHON)
MODE ?= compose
SDK := platform/data-engineering-sdk
WHEELS := artifacts/wheels
export PIP_DISABLE_PIP_VERSION_CHECK := 1
export SOURCE_DATE_EPOCH ?= 1797033600

.PHONY: preflight install-dev wheel contracts lint test check smoke-analytics smoke-ml fixture-sftp
fixture-sftp:
	$(PYTHON) -m scripts.sftp_fixture

preflight:
	$(PYTHON) -m scripts.preflight --mode "$(MODE)"

install-dev:
	$(PYTHON) -m pip install --no-deps --no-build-isolation -e $(SDK)

wheel:
	$(PYTHON) -m pip wheel --no-index --no-deps --no-build-isolation --wheel-dir $(WHEELS) ./$(SDK) ./simulators ./pipelines
	cd $(WHEELS) && sha256sum axiz_data_engineering-0.1.0-py3-none-any.whl axiz_simulators-0.1.0-py3-none-any.whl axiz_pipelines-0.1.0-py3-none-any.whl > SHA256SUMS

contracts:
	$(PYTHON) -m scripts.dag_catalog
	$(PYTHON) -m scripts.acceptance
	$(PYTHON) -m scripts.naming

.PHONY: test-naming
test-naming:
	PYTHONPATH=pipelines/src $(PYTHON) -m scripts.naming --live

lint:
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff format --check .
	$(PYTHON) -m mypy
	bash -n infrastructure/init/airflow-pools.sh
	bash -n tests/integration/g0/runtime.sh
	bash -n tests/integration/g0/create-role.sh
	bash -n tests/integration/lakehouse/create-catalog-db.sh
	shellcheck infrastructure/init/*.sh tests/integration/g0/*.sh tests/integration/lakehouse/*.sh tests/integration/rest/*.sh tests/integration/metadata/*.sh

test:
	$(PYTHON) -m pytest -m 'not integration' --junitxml=artifacts/reports/local.xml

check: contracts lint test
	$(PYTHON) -m pip check

smoke-analytics:
	$(PYTHON) -m pytest -m integration tests/integration/test_parquet.py --junitxml=artifacts/reports/analytics.xml

smoke-ml:
	PYTHONPATH=artifacts/ml-deps:pipelines/src OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 $(ML_PYTHON) -m scripts.smoke_ml

.PHONY: test-semantic
.PHONY: semantic-author
semantic-author:
	PYTHONPATH=pipelines/src:semantic/src:. $(PYTHON) -m pe.axiz.semantic.authoring $(ARGS)

test-semantic:
	PYTHONPATH=artifacts/semantic-deps $(WORKER_PYTHON) -m pytest -q tests/integration/semantic/controls.py --junitxml=artifacts/reports/semantic.xml

.PHONY: smoke-airflow
smoke-airflow: wheel fixture-sftp
	docker build --network=none -f tests/integration/g0/Dockerfile -t edep-g0-airflow:3.4.1 .
	docker build --network=none -t edep-spark-base:4.1.4 infrastructure/images/spark-base
	docker build --network=none -t edep-g0-worker:3.4.1 infrastructure/images/airflow-worker-base
	$(PYTHON) -m scripts.g0_airflow

LAKE_PYTHON ?= .venv-spark/bin/python
.PHONY: lakehouse-deps smoke-lakehouse
lakehouse-deps:
	uv pip install --require-hashes --only-binary=:all: --target artifacts/duckdb-deps -r locks/requirements-duckdb.lock
	PYTHONPATH=artifacts/duckdb-deps $(PYTHON) -m scripts.lakehouse.dependencies --download

smoke-lakehouse:
	$(LAKE_PYTHON) -m scripts.g0_lakehouse

WORKER_PYTHON ?= .venv-g0/bin/python
PREVIEW_PYTHON ?= .venv-security/bin/python
.PHONY: smoke-tink smoke-custody install-probe-sdk
PROBE_ENVS = $(WORKER_PYTHON) $(PREVIEW_PYTHON)
install-probe-sdk: wheel
	@set -e; for python in $(PROBE_ENVS); do \
		uv pip install --offline --no-deps --reinstall --python "$$python" $(WHEELS)/axiz_data_engineering-0.1.0-py3-none-any.whl; \
		uv pip check --python "$$python"; \
	done

smoke-tink: install-probe-sdk
	PREVIEW_PYTHON="$(PREVIEW_PYTHON)" $(WORKER_PYTHON) -m pytest -q tests/security/tink_g0.py --junitxml=artifacts/reports/tink.xml

smoke-custody: PROBE_ENVS = $(WORKER_PYTHON)
smoke-custody: install-probe-sdk
	uv pip install --offline --no-deps --reinstall --python $(WORKER_PYTHON) $(WHEELS)/axiz_simulators-0.1.0-py3-none-any.whl
	uv pip check --python $(WORKER_PYTHON)
	$(WORKER_PYTHON) -m pytest -q tests/integration/custody/scenarios.py --junitxml=artifacts/reports/custody.xml

.PHONY: source-image
source-image: wheel
	$(WORKER_PYTHON) -m scripts.build_source

.PHONY: rest-images smoke-rest
rest-images: source-image
	uv pip install --target artifacts/crypto-deps --python $(WORKER_PYTHON) --require-hashes --only-binary=:all: -r locks/requirements-tink.lock
	docker build --network=none -f tests/integration/g0/Dockerfile -t edep-g0-airflow:3.4.1 .
	docker build --network=none -f tests/integration/rest/Dockerfile -t edep-rest-airflow:3.4.1 .
	uv pip install --offline --no-deps --reinstall --python $(WORKER_PYTHON) $(foreach pkg,data_engineering pipelines simulators,$(WHEELS)/axiz_$(pkg)-0.1.0-py3-none-any.whl)
	uv pip check --python $(WORKER_PYTHON)

smoke-rest: rest-images
	$(WORKER_PYTHON) -m scripts.g0_rest

.PHONY: smoke-settlements test-rest test-sftp test-quality test-data-protection demo-quality-six demo-secure-preview
smoke-settlements: rest-images
	$(WORKER_PYTHON) -m scripts.g0_settlements

test-rest: rest-images
	$(WORKER_PYTHON) -m pytest -q tests/integration/rest/checks.py --junitxml=artifacts/reports/rest.xml

test-sftp: rest-images
	$(WORKER_PYTHON) -m pytest -q tests/integration/custody/settlements.py --junitxml=artifacts/reports/revision.xml

test-quality: wheel
	uv pip install --offline --no-deps --reinstall --python $(WORKER_PYTHON) $(foreach pkg,data_engineering pipelines simulators,$(WHEELS)/axiz_$(pkg)-0.1.0-py3-none-any.whl)
	$(WORKER_PYTHON) -m pytest -q tests/integration/custody/quality.py tests/integration/custody/adjustments.py --junitxml=artifacts/reports/quality.xml

test-data-protection: rest-images
	PREVIEW_PYTHON="$(PREVIEW_PYTHON)" $(WORKER_PYTHON) -m pytest -q tests/security/tink_g0.py tests/integration/custody/scenarios.py tests/integration/custody/settlements.py tests/integration/custody/storage.py --junitxml=artifacts/reports/data-protection.xml

demo-quality-six:
	$(PYTHON) -m scripts.isolated_compose --mode "$(MODE)" --scale small --quality

demo-secure-preview: demo-quality-six

.PHONY: smoke-silver
smoke-silver: rest-images
	G0_SILVER_PYTHON="$(abspath $(LAKE_PYTHON))" $(WORKER_PYTHON) -m pytest -s -q tests/integration/custody/settlements.py --junitxml=artifacts/reports/silver.xml

.PHONY: test-source
test-source: wheel
	uv pip install --offline --no-deps --reinstall --python $(WORKER_PYTHON) $(WHEELS)/axiz_pipelines-0.1.0-py3-none-any.whl
	$(WORKER_PYTHON) -m pytest -q tests/integration/source/relational.py -k 'consistency or outbox or income' --junitxml=artifacts/reports/source.xml

.PHONY: smoke-masters test-master-commit
smoke-masters: rest-images
	$(WORKER_PYTHON) -m pytest -s -q tests/integration/source/relational.py::test_master_dag --junitxml=artifacts/reports/masters.xml

test-master-commit: rest-images
	$(WORKER_PYTHON) -m pytest -q tests/integration/source/relational.py::test_atomic_cut --junitxml=artifacts/reports/master-commit.xml

.PHONY: smoke-events
smoke-events: wheel
	uv pip install --offline --no-deps --reinstall --python $(WORKER_PYTHON) $(WHEELS)/axiz_pipelines-0.1.0-py3-none-any.whl
	$(WORKER_PYTHON) -m scripts.g0_events

.PHONY: smoke-metadata
smoke-metadata:
	$(WORKER_PYTHON) -m scripts.g0_metadata

.PHONY: report-g0
report-g0:
	$(PYTHON) -m scripts.g0_summary

COMPOSE = docker compose --env-file .env -f infrastructure/compose.yaml
HOST_COMPOSE = $(COMPOSE) -f infrastructure/compose.host.yaml
BUILD ?= 0
PLATFORM_PYTHON ?= .venv-platform/bin/python
SCALE ?= tiny
.PHONY: bootstrap build-base start start-host-infra stop seed status routes prepare-platform
prepare-platform: wheel
	@test -x "$(PLATFORM_PYTHON)" || uv venv --python 3.12 .venv-platform
	uv pip install --python $(PLATFORM_PYTHON) --require-hashes --only-binary=:all: -r locks/requirements-platform.lock
	uv pip install --offline --no-deps --reinstall --python $(PLATFORM_PYTHON) $(WHEELS)/axiz_data_engineering-0.1.0-py3-none-any.whl
	uv pip install --require-hashes --no-deps --python $(PLATFORM_PYTHON) --target artifacts/watcher -r locks/requirements-watcher.lock
	uv pip install --require-hashes --only-binary=:all: --no-deps --python $(PLATFORM_PYTHON) --target artifacts/airflow-deps -r locks/requirements-airflow.lock
	mkdir -p artifacts/reports/startup
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/platform-deps -r locks/requirements-platform.lock
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/excel-deps -r locks/requirements-excel.lock
	uv pip install --require-hashes --no-deps --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/duckdb-deps -r locks/requirements-duckdb.lock
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/semantic-deps -r locks/requirements-semantic.lock
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/crypto-deps -r locks/requirements-tink.lock
	uv pip install --require-hashes --python $(PLATFORM_PYTHON) --target artifacts/flink-deps -r locks/requirements-flink.lock
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/lab-deps -r locks/requirements-analytics.lock
	uv pip install --require-hashes --only-binary=:all: --python $(PLATFORM_PYTHON) --target artifacts/ml-deps -r locks/requirements-ml.lock
	$(PYTHON) -m scripts.connect_plugins
	PYTHONPATH=artifacts/duckdb-deps $(PYTHON) -m scripts.lakehouse.dependencies --download
	uv pip install --offline --no-deps --reinstall --python $(PLATFORM_PYTHON) $(WHEELS)/axiz_simulators-0.1.0-py3-none-any.whl
	$(PLATFORM_PYTHON) -m scripts.bootstrap

build-base: prepare-platform
	docker compose -f infrastructure/compose.build.yaml build

bootstrap: build-base
	$(PLATFORM_PYTHON) -m scripts.build_source
	$(COMPOSE) build
	$(PYTHON) -m scripts.preflight --mode compose

start:
	$(COMPOSE) up $(if $(filter 1,$(BUILD)),--build,--no-build)

start-host-infra:
	$(HOST_COMPOSE) up --no-build postgres-airflow redis postgres-platform postgres-source mongo-source sftp rustfs kafka kafka-connect polaris openmetadata-server spark-master spark-worker-1 spark-worker-2 flink-taskmanager grafana prometheus otel-collector cadvisor mailpit openmetadata-search flink-jobmanager platform-init polaris-init openmetadata-migrate

.PHONY: run-host stop-host test-host test-host-spark
run-host:
	$(PYTHON) -m scripts.host_runtime

test-host:
	$(PYTHON) -m scripts.host_runtime --probe

test-host-spark:
	$(PLATFORM_PYTHON) -m scripts.host_spark

stop-host:
	$(PYTHON) -m scripts.host_runtime --stop
	$(HOST_COMPOSE) stop --timeout 30

stop:
	$(COMPOSE) stop --timeout 30

status:
	$(PYTHON) -m scripts.status --mode $(MODE)

routes:
	$(PYTHON) -m scripts.status --mode $(MODE) --routes

seed:
	$(COMPOSE) run --rm --no-deps -e DATA_SCALE=$(SCALE) seed

.PHONY: demo
demo: status
	$(PLATFORM_PYTHON) -m scripts.demo

.PHONY: ready
ready:
	$(COMPOSE) up --no-build --no-deps --exit-code-from ready ready

.PHONY: test-models report-airflow
test-models:
	PYTHONPATH=artifacts/ml-deps:pipelines/src:simulators/src EDEP_ML=$(CURDIR)/ml OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 $(WORKER_PYTHON) -m pytest -q tests/integration/ml/metrics.py tests/integration/ml/concept_drift.py --junitxml=artifacts/reports/models.xml
	$(MAKE) smoke-ml ML_PYTHON=$(PLATFORM_PYTHON)

.PHONY: test-ml-monitoring
test-ml-monitoring:
	PYTHONPATH=artifacts/ml-deps:pipelines/src:simulators/src EDEP_ML=$(CURDIR)/ml OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 $(WORKER_PYTHON) -m pytest -qs tests/integration/ml/monitoring.py --junitxml=artifacts/reports/ml-monitoring.xml

report-airflow:
	$(PLATFORM_PYTHON) -m scripts.implementation_report

.PHONY: test-retention
test-retention:
	PYTHONPATH=pipelines/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/streaming/retention.py --junitxml=artifacts/reports/retention.xml

.PHONY: test-activation
test-activation:
	bash tests/integration/ml/activation.sh

DEMO = $(PLATFORM_PYTHON) -m scripts.demo --timeout 2700
.PHONY: demo-ingestion demo-medallion demo-ml demo-streaming test-streaming test-ingestion test-observability
demo-ingestion: demo
	$(DEMO) --wait-for-windows kafka_event_dispatch cdc_ingestion_reconciliation

demo-medallion: status
	$(DEMO) reference_data_processing
	$(DEMO) authorizations_silver
	$(DEMO) payments_silver
	$(DEMO) settlements_silver disputes_silver
	$(DEMO) financial_reconciliation
	$(DEMO) financial_gold_build
	$(DEMO) metadata_inventory
	$(DEMO) metadata_lineage_sync metadata_quality_sync metadata_governance_sync
	$(DEMO) gold_iceberg_publication
	$(DEMO) settlement_export semantic_model_build
	$(DEMO) semantic_publication

demo-ml: status
	$(DEMO) --risk-history master_data_ingestion disputes_ingestion
	$(DEMO) --risk-history reference_data_processing disputes_silver
	$(DEMO) --risk-history financial_gold_build
	$(DEMO) --risk-history gold_iceberg_publication
	$(DEMO) ml_feature_build
	$(DEMO) credit_risk_training transaction_fraud_training merchant_risk_training
	$(DEMO) ml_model_validation
	$(DEMO) ml_governance_sync
	$(DEMO) ml_batch_inference ml_performance_evaluation ml_drift_monitoring

demo-streaming: status
	$(DEMO) payments_stream_supervision cdc_connector_control
	$(DEMO) payments_replay
	$(DEMO) flink_operational_reconciliation ml_batch_inference
	$(DEMO) mesh_operations_control

.PHONY: test-topics test-bronze
test-bronze:
	$(COMPOSE) exec -T airflow-worker python -B - < tests/integration/streaming/bronze_readback.py

test-topics:
	$(COMPOSE) run --no-deps -T --rm -e PYTHONPATH=/opt/edep -v "$(CURDIR)/tests/integration/streaming/topic_policy.py:/opt/tests/topic_policy.py:ro" --entrypoint python platform-init -B /opt/tests/topic_policy.py

.PHONY: test-broker-replay
.PHONY: test-format-recovery
test-format-recovery:
	$(COMPOSE) exec -T airflow-worker python -B - < tests/integration/lakehouse/interruption.py

test-broker-replay:
	$(COMPOSE) exec -T spark-streaming python3 -B - < tests/integration/streaming/broker_replay.py

test-streaming: status test-topics
	$(COMPOSE) run --no-deps -T --rm -e PYTHONPATH=/opt/edep \
		-v "$(CURDIR)/infrastructure/init/streaming.py:/opt/edep/infrastructure/init/streaming.py:ro" \
		-v "$(CURDIR)/pipelines/config/processing_registry.yaml:/opt/edep/pipelines-config/processing_registry.yaml:ro" \
		-v "$(CURDIR)/tests/integration/streaming/windows.py:/opt/tests/windows.py:ro" \
		--entrypoint python platform-init -B /opt/tests/windows.py

.PHONY: test-delivery
test-delivery: wheel
	PYTHONPATH=pipelines/src:simulators/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/custody/delivery.py tests/integration/custody/delivery_queue.py --junitxml=artifacts/reports/delivery.xml

.PHONY: test-restore test-coordinated-backup backup restore verify-backup resume-backup
test-restore:
	$(PYTHON) -m scripts.restore_drill

test-coordinated-backup:
	$(PYTHON) -m scripts.isolated_compose --mode compose --coordinated-backup

backup:
	$(PYTHON) -m scripts.volume_backup backup --mode "$(MODE)" --path "$(BACKUP_DIR)" $(if $(filter 1,$(QUIESCE)),--quiesce)

restore:
	$(PYTHON) -m scripts.volume_backup restore --path "$(BACKUP_DIR)" --project "$(RESTORE_PROJECT)"

verify-backup:
	$(PYTHON) -m scripts.volume_backup verify --path "$(BACKUP_DIR)"

resume-backup:
	$(PYTHON) -m scripts.volume_backup resume --project "$(or $(COMPOSE_PROJECT_NAME),edep)"

.PHONY: test-financial-recovery
test-financial-recovery:
	PYTHONPATH=pipelines/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/financial/reconciliation.py --junitxml=artifacts/reports/financial-recovery.xml

.PHONY: test-semantic-activation
test-semantic-activation:
	PYTHONPATH=artifacts/semantic-deps:pipelines/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/semantic/activation.py --junitxml=artifacts/reports/semantic-activation.xml

.PHONY: test-alert-delivery test-operations-report
test-alert-delivery:
	PYTHONPATH=$(SDK)/src:pipelines/src:simulators/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/operations/alert_delivery.py --junitxml=artifacts/reports/alert-delivery.xml

test-operations-report:
	PYTHONPATH=$(SDK)/src:pipelines/src:simulators/src:. $(WORKER_PYTHON) -m pytest -q tests/integration/operations/snapshots.py --junitxml=artifacts/reports/operations-report.xml

.PHONY: mesh-status alert-status
mesh-status:
	$(PLATFORM_PYTHON) -m scripts.operations_status

alert-status:
	$(PLATFORM_PYTHON) -m scripts.operations_status --alert "$(ALERT_ID)"

test-ingestion: test-source test-master-commit test-rest test-sftp test-quality

test-observability:
	$(PLATFORM_PYTHON) -m scripts.observability

.PHONY: test-graph test-alerts test-semantic-live validate-mode
test-graph:
	$(PLATFORM_PYTHON) -m scripts.runtime_graph

test-alerts: test-observability

test-semantic-live:
	$(PYTHON) -m scripts.semantic verify

validate-mode: check preflight
	$(PYTHON) -m compileall -q pipelines/src pipelines/dags pipelines/jobs simulators/src infrastructure/init scripts platform/data-engineering-sdk/src
	cd $(WHEELS) && sha256sum --check SHA256SUMS
	$(PLATFORM_PYTHON) -m scripts.runtime_mode --mode $(MODE)
	$(MAKE) test-graph report-airflow test-observability test-interfaces test-semantic-live report-g0

.PHONY: demo-governance test-governance test-catalog test-metadata-access
test-catalog:
	PYTHONPATH=pipelines/src $(WORKER_PYTHON) -m scripts.catalog_coverage

test-governance: test-graph test-catalog
	PYTHONPATH=pipelines/src $(WORKER_PYTHON) -m scripts.governance

test-metadata-access:
	PYTHONPATH=pipelines/src $(WORKER_PYTHON) -m scripts.metadata_access

demo-governance: test-governance
	@cat artifacts/reports/gobierno.md

.PHONY: candidate
candidate: contracts
	$(PYTHON) -m scripts.candidate

.PHONY: verify-candidate
verify-candidate: wheel
	$(PYTHON) -m scripts.verify_candidate

.PHONY: sbom demo-mesh
sbom:
	$(PYTHON) -m scripts.sbom --output artifacts/release/bom.json

demo-mesh: candidate bootstrap
	$(PYTHON) -m scripts.isolated_compose --mode "$(MODE)" --scale "$(SCALE)" --mesh --quality

.PHONY: report-release
report-release:
	$(PYTHON) -m scripts.lab_report

.PHONY: acceptance-status
acceptance-status:
	$(PYTHON) -m scripts.qualification

.PHONY: host-env
host-env: wheel
	$(PYTHON) -m scripts.host_env

.PHONY: test-interfaces
test-interfaces:
	$(PLATFORM_PYTHON) -m scripts.interfaces

.PHONY: prepare-rtm test-stream-benchmark test-incremental
prepare-rtm:
	$(PYTHON) -m scripts.rtm

test-stream-benchmark:
	$(WORKER_PYTHON) -m scripts.stream_benchmark

.PHONY: test-flink-scoring
test-flink-scoring:
	PYTHONPATH=artifacts/ml-deps:pipelines/src:. OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 artifacts/conda/envs/edep-flink/bin/python tests/integration/streaming/scoring.py

DELTA_TEST_JARS = artifacts/jars/delta-spark_4.1_2.13-4.3.1.jar,artifacts/jars/delta-storage-4.3.1.jar
SPARK_LOCAL = artifacts/conda/envs/edep-spark/bin
SPARK_TEST = SPARK_LOCAL_IP=127.0.0.1 PYTHONPATH="$(CURDIR)/pipelines/src:$(CURDIR)/platform/data-engineering-sdk/src:$(CURDIR)" PYSPARK_PYTHON="$(CURDIR)/$(SPARK_LOCAL)/python" PYSPARK_DRIVER_PYTHON="$(CURDIR)/$(SPARK_LOCAL)/python" $(SPARK_LOCAL)/spark-submit --master 'local[2]' --driver-memory 688m --conf spark.ui.showConsoleProgress=false --jars $(or $(1),artifacts/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar)
test-incremental:
	PYTHONPATH=pipelines/src $(WORKER_PYTHON) -m pytest -q tests/integration/lakehouse/maintenance.py --junitxml=artifacts/reports/maintenance.xml
	$(SPARK_TEST) tests/integration/lakehouse/incremental.py
	$(call SPARK_TEST,$(DELTA_TEST_JARS)) tests/integration/lakehouse/retention.py
	$(SPARK_TEST) tests/integration/streaming/stateful.py

.PHONY: test-flink-control
test-flink-control:
	PYTHONPATH=pipelines/src $(WORKER_PYTHON) -m pytest -q tests/integration/streaming/recovery.py tests/integration/streaming/resilience.py --junitxml=artifacts/reports/flink-control.xml

.PHONY: test-isolated-compose
test-isolated-compose:
	$(PYTHON) -m scripts.isolated_compose

.PHONY: report-recovery report-checkpoint-recovery
report-checkpoint-recovery:
	$(PLATFORM_PYTHON) -m scripts.recovery_report --checkpoint

report-recovery:
	$(PLATFORM_PYTHON) -m scripts.recovery_report

.PHONY: test-isolated-host report-models
test-isolated-host:
	$(PYTHON) -m scripts.isolated_compose --mode host

report-models:
	$(PYTHON) -m scripts.model_monitoring

.PHONY: validate-all
validate-all: candidate wheel
	$(PYTHON) -m scripts.validate_all --scale "$(SCALE)"

.PHONY: release
release: candidate wheel
	$(PYTHON) -m scripts.validate_all --scale "$(SCALE)" --release
