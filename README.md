# Plataforma de datos con Apache Airflow

Laboratorio de datos financieros sintéticos con ingesta por lotes, microbatch y streaming continuo. Airflow orquesta la ingesta, las transformaciones, el gobierno de datos y el ciclo de modelos de riesgo. Los consumidores consultan publicaciones financieras versionadas mediante PostgreSQL y una capa semántica.

| Modalidad | Motor | Flujo |
|---|---|---|
| Lote e incremental | Python, Spark y DuckDB | Ingesta SFTP, REST, PostgreSQL y MongoDB. Conciliación, publicación financiera y análisis SQL |
| Microbatch | Spark Structured Streaming | Lectura de Kafka con `foreachBatch` y escritura en Bronze. Incluye cambios de PostgreSQL y MongoDB capturados por Debezium |
| Streaming continuo | Flink | Correlación de pagos, señales de riesgo y predicciones con estado, checkpoints y savepoints |

```mermaid
flowchart LR
    Databases[PostgreSQL y MongoDB] --> Bronze[Bronze en RustFS]
    Files[SFTP y REST] --> Bronze
    Databases --> Kafka[Debezium y Kafka]
    Kafka --> Micro[Spark Structured Streaming]
    Micro --> Bronze
    Kafka --> Flink[Flink]
    Flink --> Kafka
    Bronze --> Silver[Silver en Iceberg]
    Silver --> Gold[Gold financiero y Gold ML]
    Gold --> Serving[PostgreSQL y capa semántica]
    Airflow[Airflow] -.-> Bronze
    Airflow -.-> Silver
    Airflow -.-> Gold
    Graph[OpenMetadata] -.-> Bronze
    Graph -.-> Silver
    Graph -.-> Gold
    Monitor[Prometheus, Grafana y OpenTelemetry] -.-> Airflow
```

RustFS ofrece almacenamiento compatible con S3 y Polaris administra el catálogo Iceberg. PostgreSQL también guarda los metadatos de Airflow, los registros de control y las versiones publicadas. El entorno de formatos compara Iceberg, Delta y Parquet en un espacio de almacenamiento aislado.

## Arranque con Docker Compose

Instalar Docker Engine con el complemento Compose, Python 3.12, uv y OpenSSH. El primer arranque descarga imágenes y dependencias. Preparar el entorno de desarrollo en la raíz del repositorio.

```bash
python3.12 -m venv .venv
uv pip sync --python .venv/bin/python --require-hashes --only-binary=:all: locks/requirements-dev.lock
make install-dev
make bootstrap
make start
```

`make start` mantiene Compose en primer plano. Esperar a que termine `ready` y consultar el estado desde otra terminal.

```bash
make status
make routes
make demo
make report-airflow
```

`make routes` lista las interfaces publicadas en loopback. El usuario inicial de Airflow es `admin`. Su clave local está en `.secrets/platform/airflow/airflow_admin`. Mantener `.env`, `.secrets/` y los volúmenes juntos para recuperar el laboratorio. El perfil `tiny` carga una semilla sintética. Si se reinicia un componente aislado, usar `make ready` para renovar las sondas.

### Modo host

El modo host instala las aplicaciones en entornos Conda en Linux x86_64 y conserva los servicios de infraestructura en Docker. Requiere Conda, JDK 17, Bubblewrap y nftables. Configurar `JAVA_HOME` para el JDK que ejecutará Spark. Los entornos se instalan a partir de [los manifiestos](environments/) y [los archivos de bloqueo](locks/).

```bash
make host-env
make preflight MODE=host
make test-host
```

Arrancar esta modalidad con un proyecto aislado y los puertos del laboratorio libres. Ejecutar `make start-host-infra` en una terminal y `make run-host` en otra después del arranque de los servicios. El supervisor instala y verifica las reglas temporales de nftables antes de iniciar las aplicaciones. Verificar con `make status MODE=host`, `make routes MODE=host` y `make test-host-spark`. Los registros quedan en `artifacts/host/`.

## Datos y nombres

Los nuevos activos usan nombres de negocio en minúsculas. Las tablas, los DAG y las tareas usan `snake_case`. Los prefijos de Gold identifican dimensiones, hechos y agregados. Los esquemas de consumo y de control identifican la responsabilidad del objeto.

| Capa | Ubicación y ejemplos |
|---|---|
| Bronze por lote | `s3://bronze/payments/settlements/`, `s3://bronze/payments/authorizations/`, `s3://bronze/reference/masters/` |
| Bronze de MongoDB | `s3://bronze/risk/dispute_cases/route=incremental/batch_id=<uuid>/attempt_id=<uuid>/`. El manifiesto agrupa las páginas y los cursores de `disputes` e `investigations` |
| Bronze de Kafka y CDC | `s3://bronze/stream/<topic>/generation=<uuid>/<sha256>.jsonl`. El registro vincula partición, offset y posición con el objeto |
| Silver | `lake.silver.authorizations`, `lake.silver.fx_rates`, `lake.silver.credit_account_history`, `lake.silver.risk_predictions` |
| Gold financiero | `lake.gold.dim_customer`, `lake.gold.fct_payments`, `lake.gold.mart_daily_payment_metrics` |
| Gold ML | `lake.gold_ml.risk_features`, `lake.gold_ml.risk_labels`, `lake.gold_ml.predictions` |
| Consumo y operación | `semantic.payment_activity`, `control.stream_window`, `ml_control.activation`, `ops_reporting.batch_scores` |

Los [contratos de Bronze](pipelines/src/pe/axiz/pipelines/jobs/python/bronze_paths.py) conservan la URI de los originales comprometidos para que se puedan releer. Silver conserva las vigencias de clientes y comercios con intervalos `valid_from <= t < valid_to`. Las escrituras incrementales de Iceberg comparan por grano y contenido con la reconstrucción del corte completo. Si un corte se repite sin cambios, se conserva el snapshot.

Spark solicita por defecto un microlote cada dos segundos y limita la lectura a 5.000 posiciones Kafka por disparo. P31 despacha ventanas Bronze cerradas. Su registro permite reentregar los avisos y deduplicarlos por ID de ventana. Flink calcula las ventanas con `occurred_at`. Los tópicos de riesgo usan `LogAppendTime` para que la retención se mida desde la escritura en Kafka.

## Procesamiento y consumo

El esquema `semantic` de PostgreSQL, en la base `warehouse`, contiene vistas SQL ordinarias
sobre las proyecciones certificadas de `gold_store`. P28 verifica contratos, cardinalidad y
permisos. P29 activa la release y `semantic.release_context` identifica el corte publicado.
Las vistas de crédito, fraude y comercio agregan cohortes maduras y muestran las evaluaciones
disponibles por versión y canal. La vista de comercio incluye la categoría de origen cuando el
corte histórico la conserva.

| Comando | Qué ejecuta |
|---|---|
| `make demo-ingestion` | Ingesta del entorno, despacho de ventanas y conciliación de CDC |
| `make demo-medallion` | Silver, conciliación, construcción de Gold, comprobaciones de gobierno y publicación financiera y semántica |
| `make demo-streaming` | Supervisión de Spark y Flink, replay, conciliación de señales y control operacional |
| `make demo-ml` | Preparación de features y etiquetas, entrenamiento, validación, evaluación y monitoreo |
| `make test-bronze` | Relectura de manifiestos, archivos y entregas comprometidas con verificación de huellas |
| `make test-streaming` | Inventario de tópicos y comprobaciones de ventanas Kafka |

Usar datos nuevos si se quiere comprobar un disparo automático por llegada. Para probar Gold, completar primero la ingesta y la conciliación de CDC. P15 concilia por fecha y moneda y P16 construye Gold. P26 valida la evidencia de catálogo antes de activar la versión. P17 entrega liquidaciones a los receptores registrados. P28 y P29 compilan y publican la versión semántica.

Para una consulta semántica, elegir una versión con `describe`. La fecha final del intervalo se excluye. La consulta usa métricas y dimensiones declaradas en el contrato y la cuenta `semantic_reader`.

```bash
.venv/bin/python -m scripts.semantic describe
.venv/bin/python -m scripts.semantic metrics
.venv/bin/python -m scripts.semantic dimensions --metric captured_payment_volume
.venv/bin/python -m scripts.semantic query --metric captured_payment_volume \
  --start 2026-01-01 --end 2026-01-31 --release "$SEMANTIC_RELEASE_ID"
.venv/bin/python -m scripts.semantic verify
```

`make semantic-author ARGS="--help"` muestra las operaciones de exportación, validación, comparación e importación de modelos semánticos. Los ensayos de formatos y replay se ejecutan con cortes congelados y espacios de trabajo propios. `make prepare-rtm` y `make test-stream-benchmark` preparan y ejecutan la comparación aislada de procesadores con un broker temporal.

## Gobierno, acceso y monitoreo

OpenMetadata ofrece inventario de activos, glosario, clasificación, responsables, contratos, linaje y resultados de calidad. G01 sincroniza inventario, G02 registra linaje y G03 sincroniza resultados de validación de calidad. G04 reúne los controles de gobierno en una atestación vinculada al corte y a los snapshots. Los permisos efectivos se aplican en PostgreSQL, Polaris, RustFS y Kafka.

Airflow y Spark emiten eventos OpenLineage a `data.lineage.events.v1`. La tarea `sync_executions`
de G02 confirma la ejecución en OpenMetadata antes de guardar el offset. El grafo de datos se
verifica contra las capturas, manifiestos y snapshots comprometidos.

`make demo-governance` ejecuta el recorrido de gobierno. `make test-governance` comprueba el grafo de DAG y el catálogo. `make test-metadata-access` comprueba accesos. El [registro de procesamiento](pipelines/config/processing_registry.yaml) describe dominios, mallas, disparadores y motores de cada DAG.

<!-- governance:start -->
| Área DAMA-DMBOK | Control aplicado | Comprobación en Airflow | Activo de ejemplo |
|---|---|---|---|
| Data Governance | G04 valida responsables, términos y contratos de pagos antes de la publicación de Gold. Consultar el propietario y los términos del activo en OpenMetadata | G04 `sync_contracts` (AT-148/149) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.fct_payments), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.fct_payments) |
| Data Architecture | G01 inventaría los servicios y capas. G02 publica el recorrido de una fuente a una tabla Iceberg en la vista Lineage | G02 `upsert_edges` (AT-144/145) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.mart_daily_payment_metrics), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.mart_daily_payment_metrics) |
| Data Modeling & Design | G01 sincroniza el esquema de `lake.silver.authorizations`. G04 comprueba la vinculación con el contrato y los términos | G01 `ingest_inventory` (AT-144/145/149) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.authorizations), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.authorizations) |
| Data Storage & Operations | G01 registra ubicación y snapshot. Los manifiestos Bronze permiten verificar los archivos de RustFS con `make test-bronze` | G01 `ingest_inventory` (AT-143/144) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.fct_settlements), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.fct_settlements) |
| Data Security | G04 verifica la clasificación de activos. `make test-metadata-access` comprueba los accesos al catálogo y los controles del laboratorio | G04 `sync_contracts` (AT-148/149) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.cards), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.cards) |
| Data Integration & Interoperability | G02 publica dependencias de activo y columna. `make smoke-lakehouse` comprueba lectura Iceberg desde distintos motores | G02 `upsert_edges` (AT-144/145/149) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.payments), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.payments) |
| Document & Content Management | G01 registra como activos los archivos de liquidaciones SFTP y sus manifiestos Bronze. `make test-sftp` comprueba la ingesta | G01 `ingest_inventory` (AT-144/145) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.settlements), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.settlements) |
| Reference & Master Data | P09 consolida vigencias y claves de referencia. G01 y G04 registran el esquema y los términos de los maestros | G01 `ingest_inventory` (AT-145/149) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.merchants), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.merchants) |
| Data Warehousing & BI | P16 construye `lake.gold.fct_payments`. P29 publica sus vistas de consumo. G02 registra los vínculos de linaje | G02 `upsert_edges` (AT-144/145/149) | [UI](http://127.0.0.1:8585/table/edep_pg.warehouse.semantic.payment_activity), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_pg.warehouse.semantic.payment_activity) |
| Metadata Management | G01 y G02 sincronizan activos, esquemas y dependencias. Consultar Explore y Lineage en OpenMetadata | G01 `ingest_inventory` (AT-144/145) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.dim_currency), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.dim_currency) |
| Data Quality Management | G03 publica casos y resultados de las comprobaciones sobre el corte. G04 verifica la evidencia que P26 usa para publicar | G03 `publish_results` (AT-146/147/150) | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.settlements), [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.settlements) |
<!-- governance:end -->

Prometheus recoge métricas de los servicios, OpenTelemetry recibe telemetría y Grafana combina estas métricas con vistas SQL de operación bajo el rol `grafana_reader`. O01 revisa las ejecuciones y detecta demoras desde la entrada en cola. Para P15 contrasta los cortes Silver con el historial real de Airflow para alertar por insumos vencidos o una ejecución ausente. El umbral se configura en `edep_alert_policies`. `make mesh-status` consulta el estado y `make alert-status ALERT_ID=<uuid>` consulta el acuse. `make test-observability` comprueba las sondas y `make test-alerts` verifica la entrega de alertas.

Los originales de liquidaciones y los campos protegidos usan claves Tink separadas. El [inicializador de custodia](infrastructure/init/crypto.py) valida versiones y huellas. Conservar las versiones de claves que correspondan a datos retenidos en un respaldo protegido fuera del repositorio. El visor `/lab/secure-preview` ofrece liquidaciones enmascaradas. La revelación de un campo exige autorización y escritura de auditoría. `make smoke-custody` comprueba custodia y permisos.

`make demo-quality-six` ejecuta en un proyecto aislado el caso de liquidaciones con variantes y
correcciones de origen. `make demo-secure-preview` comparte el recorrido. `make test-data-protection`
ejecuta las pruebas de custodia. Grafana consulta el historial por regla y dimensión en
`ops_reporting`.

## Modelos de riesgo

M01 publica features y etiquetas. M02, M03 y M04 entrenan modelos de crédito, fraude y riesgo de comercio. M05 valida cada candidato. La publicación requiere la decisión de un validador independiente del entrenador, y M06 comprueba la validación, la generación y el artefacto antes de activar.

Una predicción REALTIME en disputa puede resolverse mediante [approve_prediction](scripts/approve_prediction.py).
La aprobación identifica la recepción que contiene la observación congelada. Enviar ese identificador
como `resolution_id` al DAG M07 para recalcular con el artefacto original y publicar otra revisión.
M08 evalúa también las versiones anteriores que emitieron scores y publica agregados por versión y canal.
La pérdida esperada de crédito y comercio emplea una LGD sintética uniforme de 40 %. La vista
conserva el valor de ese supuesto junto al indicador publicado.

```bash
docker run --rm -it --network edep_data-net --entrypoint python edep-platform:0.1.0 \
  -m scripts.approve_model --compose --candidate "$CANDIDATE_ID" \
  --validation "$VALIDATION_ID" --expected-generation "$GENERATION" --reason "$REASON"
```

Introducir la clave del validador en la terminal. Para la primera activación, usar generación esperada cero. Disparar `ml_model_publication` con `{"approval_id":"<uuid>"}` usando el identificador de la decisión. F01 valida la aprobación y la firma antes de iniciar el modelo en Flink.

M07 publica inferencia por lote y reconcilia predicciones operativas con Silver. M08 evalúa cohortes con etiquetas maduras y conserva las revisiones. Para fraude, congela también las predicciones operativas de Flink con su snapshot y su referencia de features. Las identidades en disputa se cuentan por separado. El panel Model Performance & Risk permite filtrar las evaluaciones por canal. M09 controla drift. M10 registra la información de gobierno de modelos en OpenMetadata. `make report-models` consulta el estado del monitoreo y `make test-ml-monitoring` prueba la evaluación con PostgreSQL y RustFS aislados.

## Recuperación y mantenimiento

P18 admite `dry_run`, replay aislado de autorizaciones y publicación histórica autorizada. La simulación de `authorizations` o `merchants` devuelve la huella del corte Bronze. Para publicar, el rol `operations_approver` registra en `control.historical_publication_approval` el intervalo, el Gold vigente, esa huella y, para comercios, la ventana CDC reconciliada que contiene la corrección. Para autorizaciones se requieren además los intervalos de `control.replay_input`. El run de P18 recibe `mode=publish`, `dataset`, `start`, `end` y `request_id`. P18 verifica y congela los lotes, reejecuta los DAG de Silver y usa los controles habituales de conciliación, catálogo y publicación. El recibo final vincula la solicitud con el Gold nuevo y la versión semántica activa.

P19 admite los alcances `UNSTARTED_GOLD`, `AIRFLOW_LOGS` y `ORPHAN_OPERATION_OBJECTS`. Primero ejecuta `dry_run=true` y registra la huella del inventario. Una identidad distinta registra en `control.maintenance_retention_approval` el identificador del dry run, el alcance, su huella y el vencimiento. Con `dry_run=false`, P19 acepta sólo ese inventario. Conserva candidatos que ya empezaron a materializarse, snapshots, checkpoints, versiones de claves, artefactos de operación publicados, logs de ejecuciones activas y el último registro de cada DAG.

- Antes de detener un laboratorio con Flink activo, tramitar `STOP_WITH_SAVEPOINT` para los dos trabajos con F01 y verificar los objetos. Luego ejecutar `make stop` o `make stop-host`. Al retomar, F01 recibe el savepoint, la generación esperada y la orden autorizada de arranque. Consultar `make report-recovery`.
- P20 observa cortes Silver vigentes que aún no fueron conciliados. La solicitud de recuperación de P15 usa un ID derivado de las publicaciones de entrada y respeta el estado de pausa del DAG. `make test-financial-recovery` comprueba el recorrido.
- P17 mantiene revisiones separadas por receptor. Ante un conflicto de entrega, consultar `control.delivery_registry`. La herramienta [authorize_delivery](scripts/authorize_delivery.py) toma la publicación, el receptor, la versión esperada, un motivo y la evidencia. `make test-delivery` verifica permisos y recuperación.
- P19 simula la retención de staging con `{"scope":"P22_STAGING","experiment":"<uuid>"}`. La ejecución requiere una aprobación independiente asociada al informe de la simulación y a la huella del inventario. P24 inspecciona por defecto. La compactación requiere indicar la operación y el experimento.
- [Las migraciones](infrastructure/init/migrations/) son acumulativas. El inicializador verifica el nombre, la secuencia y la huella de cada versión aplicada. `make test-restore` prueba la restauración lógica de PostgreSQL y la conservación de las referencias de publicación.
- `make backup BACKUP_DIR=<directorio>` captura los volúmenes del proyecto detenido.
  Con `QUIESCE=1` en Compose, el controlador drena Airflow, obtiene savepoints por F01 y verifica
  su uso después de reanudar los trabajos. `make resume-backup` recupera la configuración de
  Airflow y Flink si la reanudación se interrumpe. `make test-coordinated-backup` ejecuta el ensayo aislado.
  La copia se verifica en volúmenes desechables antes de publicar el manifiesto.
  `make verify-backup BACKUP_DIR=<directorio>` repite la verificación de archivos, permisos,
  bases PostgreSQL y objetos de los savepoints en RustFS. Las claves quedan bajo custodia separada.
  `make restore BACKUP_DIR=<directorio> RESTORE_PROJECT=edep-restore-<id>` conserva los volúmenes
  restaurados en un proyecto independiente.

## Verificación y empaquetado

```bash
make check
make candidate
make verify-candidate
```

`make check` comprueba contratos, formato, tipos y pruebas locales. `make candidate` construye un ZIP reproducible bajo `artifacts/release/`, con huellas de las fuentes y de la matriz de aceptación. `make verify-candidate` extrae el ZIP en un entorno independiente y comprueba la construcción a partir de las fuentes empaquetadas.

`make demo-mesh MODE=compose SCALE=tiny` abre un proyecto aislado con cadencias aceleradas y recoge disparos cron y Assets. Comprueba el archivo ausente, la entrega SFTP en dos partes y la captura tras estabilizarse. P08 consume respuestas HTTP 429 del simulador, pasa por `up_for_retry` y verifica un solo evento del lote recuperado. P05 observa el alta, el cambio y la baja de una autorización sintética, conserva los recibos ordinarios y reprocesa dos intervalos mediante la API de backfill de Airflow. P18 solicita una corrección histórica de comercio y comprueba su vigencia SCD2 en Gold y Semantic. `MODE=host` usa el supervisor local.

`make sbom` genera un inventario CycloneDX a partir de los locks del candidato. El ZIP final incorpora ese inventario. GitHub Actions revisa las fuentes con Gitleaks, ejecuta las pruebas locales y valida la carga de DAG y los manifiestos Compose en los pull requests, tras cambios en la rama predeterminada y bajo demanda. Usa un runner hospedado por GitHub y publica el ZIP candidato, su SHA-256, el SBOM y el informe JUnit en `candidato-y-pruebas-locales`.

`make validate-all SCALE=small` ejecuta el controlador de aceptación en proyectos aislados. Requiere los puertos libres y el entorno host preparado. `make acceptance-status` genera JSON y JUnit con los resultados de cada modalidad. `mesh-scenario-coverage.json` registra la evidencia parcial, completa o ausente de los 13 escenarios de malla. `sustained-trial.json` contiene la hora medida con los calendarios de referencia, la ocupación de pools, las demoras de inicio, los intervalos SFTP y las colas. `make release` sólo publica localmente si los 562 resultados de la misma suite pasan y su evidencia conserva la huella del candidato.

La [matriz](pipelines/config/acceptance_matrix.yaml) contiene 209 pruebas de aceptación y 72 pruebas de fallo por modalidad. Esta tabla agrupa los criterios por primera comprobación.

<!-- acceptance:start -->
| Primera comprobación | AT | FT |
|---|---:|---:|
| G0 | 37 | 8 |
| G1 | 16 | 7 |
| G2 | 16 | 8 |
| G3 | 26 | 15 |
| G4 | 23 | 8 |
| G4b | 17 | 5 |
| G4c | 27 | 12 |
| G5 | 28 | 9 |
| G6 | 19 | 0 |
<!-- acceptance:end -->

## Catálogo de DAG

<!-- catalog:start -->
| Código y DAG | Dominio | Mallas | Modos | Motores | Disparadores | Capas | Finalidad |
|---|---|---|---|---|---|---|---|
| P01 [settlements_ingestion](http://127.0.0.1:8080/dags/settlements_ingestion) | settlement | mesh_ingestion | batch | python | asset-or-cron | bronze | SFTP sensor y archivos mapeados |
| P02 [fees_sftp_ingestion](http://127.0.0.1:8080/dags/fees_sftp_ingestion) | settlement | mesh_ingestion | batch | python | asset-or-cron | bronze | SFTP fees |
| P03 [adjustments_sftp_ingestion](http://127.0.0.1:8080/dags/adjustments_sftp_ingestion) | settlement | mesh_ingestion | batch | python | asset-or-cron | bronze | SFTP XLSX |
| P04 [authorizations_full_load](http://127.0.0.1:8080/dags/authorizations_full_load) | payments | mesh_ingestion | batch | python | manual | bronze | full snapshot |
| P05 [authorizations_incremental_load](http://127.0.0.1:8080/dags/authorizations_incremental_load) | payments | mesh_ingestion | incremental-batch | python | cron, backfill | bronze | cursor compuesto |
| P06 [master_data_ingestion](http://127.0.0.1:8080/dags/master_data_ingestion) | reference-data | mesh_ingestion | batch, incremental-batch | python | cron | bronze | fan-out maestros |
| P07 [disputes_ingestion](http://127.0.0.1:8080/dags/disputes_ingestion) | risk | mesh_ingestion | incremental-batch | python | cron | bronze | MongoDB delta |
| P08 [customer_fx_api_ingestion](http://127.0.0.1:8080/dags/customer_fx_api_ingestion) | reference-data | mesh_ingestion | incremental-batch | python | cron | bronze | REST paginada |
| P09 [reference_data_processing](http://127.0.0.1:8080/dags/reference_data_processing) | reference-data | mesh_silver | batch | python, spark | asset | silver | conformance/SCD2 |
| P10 [authorizations_silver](http://127.0.0.1:8080/dags/authorizations_silver) | payments | mesh_silver | incremental-batch | spark | asset | silver | MERGE autorizaciones |
| P11 [settlements_silver](http://127.0.0.1:8080/dags/settlements_silver) | settlement | mesh_silver | batch | spark | asset | silver | join liquidaciones |
| P12 [payments_stream_supervision](http://127.0.0.1:8080/dags/payments_stream_supervision) | payments | mesh_streaming | control | python, spark, flink | cron | cross-layer | supervisión de microbatch y streaming continuo |
| P13 [payments_replay](http://127.0.0.1:8080/dags/payments_replay) | payments | mesh_streaming | batch, microbatch, streaming, realtime, benchmark | python, spark, flink | manual | lab | AvailableNow y comparación de modos |
| P14 [payments_silver](http://127.0.0.1:8080/dags/payments_silver) | payments | mesh_silver, mesh_streaming | incremental-batch | spark | asset | silver | dedup/merge raw comprometido |
| P15 [financial_reconciliation](http://127.0.0.1:8080/dags/financial_reconciliation) | settlement | mesh_gold | batch | python, spark | asset | gold | conciliación |
| P16 [financial_gold_build](http://127.0.0.1:8080/dags/financial_gold_build) | payments | mesh_gold | batch, analytical-sql | spark, duckdb | asset | gold | dimensiones/hechos/marts |
| P17 [settlement_export](http://127.0.0.1:8080/dags/settlement_export) | settlement | mesh_gold | batch | python, postgresql | asset | gold | export SFTP |
| P18 [historical_reprocessing](http://127.0.0.1:8080/dags/historical_reprocessing) | operations | mesh_operations | batch, incremental-batch | python, spark | manual | cross-layer | reproceso |
| P19 [data_retention_maintenance](http://127.0.0.1:8080/dags/data_retention_maintenance) | operations | mesh_operations | maintenance | python | cron | cross-layer | retención |
| P20 [pipeline_recovery](http://127.0.0.1:8080/dags/pipeline_recovery) | operations | mesh_operations | control | python | cron | cross-layer | recovery |
| P21 [iceberg_table_lifecycle](http://127.0.0.1:8080/dags/iceberg_table_lifecycle) | operations | mesh_lakehouse | batch, maintenance | spark, pyiceberg | manual | lab | Iceberg lifecycle |
| P22 [delta_table_lifecycle](http://127.0.0.1:8080/dags/delta_table_lifecycle) | operations | mesh_lakehouse | batch | spark | manual | lab | Delta lifecycle |
| P23 [duckdb_analytics_validation](http://127.0.0.1:8080/dags/duckdb_analytics_validation) | operations | mesh_lakehouse | analytical-sql | duckdb, pyiceberg | manual | lab | interoperabilidad |
| P24 [lakehouse_table_maintenance](http://127.0.0.1:8080/dags/lakehouse_table_maintenance) | operations | mesh_lakehouse | maintenance | spark, pyiceberg | manual | lab | compactación |
| P25 [lakehouse_format_benchmark](http://127.0.0.1:8080/dags/lakehouse_format_benchmark) | operations | mesh_lakehouse | batch, analytical-sql, benchmark | spark, duckdb | manual | lab | benchmark formatos |
| P26 [gold_iceberg_publication](http://127.0.0.1:8080/dags/gold_iceberg_publication) | payments | mesh_gold | batch | spark, postgresql | asset | gold | publicación certificada |
| P27 [disputes_silver](http://127.0.0.1:8080/dags/disputes_silver) | risk | mesh_silver | incremental-batch | spark | asset | silver | disputas |
| P28 [semantic_model_build](http://127.0.0.1:8080/dags/semantic_model_build) | payments | mesh_semantic | analytical-sql | python, postgresql | asset | semantic | compiler y modelos |
| P29 [semantic_publication](http://127.0.0.1:8080/dags/semantic_publication) | payments | mesh_semantic | control, analytical-sql | python, postgresql | asset | semantic | release semántica |
| P30 [sftp_arrival_discovery](http://127.0.0.1:8080/dags/sftp_arrival_discovery) | settlement | mesh_ingestion | control | python | cron | bronze | polling SFTP autónomo, observaciones y Asset interno |
| P31 [kafka_event_dispatch](http://127.0.0.1:8080/dags/kafka_event_dispatch) | operations | mesh_streaming | control | python, kafka | kafka-event | bronze | AssetWatcher control |
| G01 [metadata_inventory](http://127.0.0.1:8080/dags/metadata_inventory) | governance | mesh_governance | control | python, openmetadata | cron, manual | cross-layer | inventario |
| G02 [metadata_lineage_sync](http://127.0.0.1:8080/dags/metadata_lineage_sync) | governance | mesh_governance | control | python, openmetadata, kafka | cron | cross-layer | linaje |
| G03 [metadata_quality_sync](http://127.0.0.1:8080/dags/metadata_quality_sync) | governance | mesh_governance | control, batch | python, openmetadata, spark, duckdb | cron | cross-layer | calidad |
| G04 [metadata_governance_sync](http://127.0.0.1:8080/dags/metadata_governance_sync) | governance | mesh_governance | control | python, openmetadata | cron, asset | cross-layer | gobierno |
| O01 [mesh_operations_control](http://127.0.0.1:8080/dags/mesh_operations_control) | operations | mesh_operations | control | python, postgresql | cron, manual | cross-layer | operación/alertas |
| M01 [ml_feature_build](http://127.0.0.1:8080/dags/ml_feature_build) | risk | mesh_ml | batch | spark, python | asset | gold | features/labels |
| M02 [credit_risk_training](http://127.0.0.1:8080/dags/credit_risk_training) | risk | mesh_ml | batch | python | manual | gold | fit crédito |
| M03 [transaction_fraud_training](http://127.0.0.1:8080/dags/transaction_fraud_training) | risk | mesh_ml | batch | python | manual | gold | fit fraude |
| M04 [merchant_risk_training](http://127.0.0.1:8080/dags/merchant_risk_training) | risk | mesh_ml | batch | python | manual | gold | fit comercio |
| M05 [ml_model_validation](http://127.0.0.1:8080/dags/ml_model_validation) | risk | mesh_ml | batch | python | asset | gold | validación candidato |
| M06 [ml_model_publication](http://127.0.0.1:8080/dags/ml_model_publication) | risk | mesh_ml | control | python, postgresql | manual | gold | aprobación publicación |
| M07 [ml_batch_inference](http://127.0.0.1:8080/dags/ml_batch_inference) | risk | mesh_ml | batch, incremental-batch | python, spark, postgresql | asset-or-cron | silver, gold | inferencia batch y reconciliar predicciones Flink mediante Silver certificada y Gold ML |
| M08 [ml_performance_evaluation](http://127.0.0.1:8080/dags/ml_performance_evaluation) | risk | mesh_ml | batch | python, spark, postgresql | cron, manual, backfill | gold | evaluación semanal |
| M09 [ml_drift_monitoring](http://127.0.0.1:8080/dags/ml_drift_monitoring) | risk | mesh_ml | batch | python, postgresql | cron, manual | gold | drift diario |
| M10 [ml_governance_sync](http://127.0.0.1:8080/dags/ml_governance_sync) | risk | mesh_ml | control | python, openmetadata | asset-or-cron | cross-layer | gobierno ML |
| F01 [flink_operational_release](http://127.0.0.1:8080/dags/flink_operational_release) | risk | mesh_streaming | control, streaming, realtime | python, flink | manual | cross-layer | release de jobs continuos con estado |
| F02 [flink_operational_reconciliation](http://127.0.0.1:8080/dags/flink_operational_reconciliation) | risk | mesh_streaming | incremental-batch | spark, python | asset | silver | reconciliación salidas Flink |
| C01 [cdc_connector_control](http://127.0.0.1:8080/dags/cdc_connector_control) | operations | mesh_ingestion, mesh_streaming | control, streaming | python, kafka-connect, debezium | cron, manual | cross-layer | supervisar captura WAL/Change Streams, lifecycle de conectores |
| C02 [cdc_ingestion_reconciliation](http://127.0.0.1:8080/dags/cdc_ingestion_reconciliation) | operations | mesh_ingestion, mesh_streaming | incremental-batch, analytical-sql | python, spark, duckdb | asset-or-cron | bronze, silver | verificar CDC, snapshots y deltas, gate y comparación de estado |
<!-- catalog:end -->
