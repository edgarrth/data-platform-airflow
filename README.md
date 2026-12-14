# Plataforma de datos con Apache Airflow

El proyecto implementa el [diseño técnico v2.13](.validation/definitions/diseno-tecnicov2.13.md) sobre datos financieros sintéticos. Airflow orquesta los procesos y el SDK Python reúne las reglas compartidas por tareas y pruebas.

| Modalidad | Ejecución | Ejemplo |
|---|---|---|
| Batch | DAGs de Airflow con Python y Spark | Carga de liquidaciones, conciliación y publicación en Gold |
| Microbatch | [Spark Structured Streaming](infrastructure/init/streaming.py) con `foreachBatch` | Ingesta de Kafka a Bronze, incluidos los cambios de PostgreSQL y MongoDB capturados por Debezium |
| Streaming continuo | [Apache Flink](pipelines/jobs/flink/live.py) con estado y checkpoints | Correlación de pagos y cálculo de señales de riesgo |

P12 (`payments_stream_supervision`) supervisa Spark y Flink. Spark intenta iniciar un microlote cada 2 segundos por defecto (`STREAM_MICROBATCH_INTERVAL`) y limita la lectura a 5.000 posiciones de Kafka por disparo. La frecuencia de disparo no garantiza una latencia de extremo a extremo. Las ventanas de publicación de Airflow se cierran por separado.

**Laboratorio en verificación.** Compose levanta 30 servicios persistentes y seis inicializadores. Ver el [balance técnico](.validation/implementacion-v2.13/estado.md) y la [consulta de los 50 DAG](.validation/implementacion-v2.13/ejecuciones.md). La aceptación final exige ejecutar 209 AT y 72 FT en las dos modalidades del diseño.

## Arranque del laboratorio

Preparar el entorno de desarrollo como se indica en «Comprobaciones locales». Se requiere Docker Engine con el complemento Compose, uv, OpenSSH y espacio para las imágenes, los paquetes y los datos. El primer arranque requiere red para obtener dependencias. El [estado de las verificaciones](.validation/implementacion-v2.13/estado.md) distingue el arranque y las pruebas funcionales de la aceptación completa.

```bash
make bootstrap
make start
```

Mantener esta terminal abierta y esperar a que termine el contenedor `ready`. Desde otra terminal en la misma carpeta, ejecutar lo siguiente.

```bash
make status
make routes
make demo
make report-airflow
```

- `bootstrap` construye las imágenes, verifica hashes y prepara el inventario local. Conservar juntos `.env`, `.secrets/platform/` y los volúmenes del proyecto. No publicar su contenido. El usuario de Airflow es `admin` y su clave local está en `.secrets/platform/airflow/airflow_admin`.
- `start` ejecuta Compose en primer plano. El perfil inicial diminuto (`tiny`) crea datos sintéticos y conserva el estado confirmado entre reinicios. Las interfaces de usuario se publican en loopback. Usar exclusivamente en un equipo privado de laboratorio. Kafka usa SASL_PLAINTEXT en redes internas.
- `status` comprueba los contenedores y la vigencia del informe de arranque. Si se reinicia un componente aislado, ejecutar `make ready` para renovar las sondas. `routes` enumera los enlaces. Los informes están en `artifacts/reports/startup/` y las evidencias en `artifacts/evidence/G0/`.
- `demo` ejecuta los DAGs de diagnóstico con la API de Airflow y restaura su estado de pausa. Los DAGs de eventos necesitan una entrada nueva para demostrar el disparo automático. La ventana Kafka cierra por volumen o a los 30 minutos. El plazo se mide desde la primera entrega de cada ventana.
- Antes de detener un laboratorio con Flink activo, tramitar `STOP_WITH_SAVEPOINT` para los dos trabajos mediante F01 y verificar los savepoints. Sólo entonces usar `make stop`. Los volúmenes se conservan. Tras el primer arranque, un JobManager que pierde su estado necesita una orden F01 explícita de recuperación. `make ready` comprueba que vuelvan las generaciones esperadas. El overlay `make start-host-infra` publica los puertos de infraestructura de la modalidad host. Mantener las dos modalidades separadas.

La ingesta dispone de los flujos de liquidaciones (P30 y P01), autorizaciones (P04 y P05), maestros (P06), documentos (P07) y API (P08). En streaming se incluyen P12, C01, P31 y C02. El [registro de procesamiento](pipelines/config/processing_registry.yaml) describe la meta completa. El registro por sí solo no acredita las ejecuciones.

## Convenciones de nombres

La capa identifica el estado de los datos. El dominio y la entidad identifican el contenido. Los nombres lógicos se mantienen entre ejecuciones. Usar inglés, minúsculas y `snake_case` en identificadores SQL, DAG, tareas y conexiones. Los nombres de servicios de Compose usan palabras separadas por guiones. Los códigos P07, F01 y M06 identifican procesos de la especificación. Las claves de lote, generación, revisión y hash identifican datos concretos dentro de una ruta estable.

| Objeto | Convención y ejemplo |
|---|---|
| Bronze por lote | `s3://bronze/<dominio>/<conjunto>/`. Liquidaciones, comisiones, ajustes y autorizaciones usan `payments/settlements`, `payments/fees`, `payments/adjustments` y `payments/authorizations`. Los maestros y referencias de la API usan `reference/masters` y `reference/customer_fx`. |
| MongoDB | `s3://bronze/risk/dispute_cases/route=incremental/batch_id=<uuid>/attempt_id=<uuid>/…`. El manifiesto del corte agrupa las colecciones `disputes` e `investigations`. Cada colección conserva sus páginas y su cursor. |
| Históricos de riesgo | `s3://bronze/risk/credit_and_merchant_history/` para exposiciones y obligaciones de PostgreSQL y `s3://bronze/risk/fraud_investigations/` para investigaciones históricas de MongoDB. |
| Kafka, CDC y señales | `s3://bronze/stream/<topic>/generation=<uuid>/<sha256>.jsonl`. El tópico completo lleva la identidad de la fuente, por ejemplo `cdc.mongo.source_disputes.disputes` o `payments.events.v1`. El registro de entregas conserva partición, offset y posición dentro del objeto. |
| Silver | `lake.silver.<entidad>` con nombres de negocio como `authorizations`, `fx_rates`, `credit_account_history` y `risk_predictions`. |
| Gold financiero | `lake.gold.dim_customer` describe una dimensión, `lake.gold.fct_payments` registra hechos y `lake.gold.mart_daily_payment_metrics` presenta agregados con grano diario por moneda. Los prefijos son los de §10 del diseño v2.13. |
| Gold ML | `lake.gold_ml.risk_features`, `lake.gold_ml.risk_labels` y `lake.gold_ml.predictions`. Las predicciones de lote referencian las características del modelo. Las operacionales referencian el snapshot Silver. |
| Consumo y control | `semantic.payment_activity` es una vista de negocio. `control.stream_window`, `ml_control.activation` y `ops_reporting.batch_scores` indican su responsabilidad mediante el esquema. Las particiones físicas de una publicación y las tablas internas de terceros mantienen sus contratos. |

El [contrato de Bronze](pipelines/src/pe/axiz/pipelines/jobs/python/bronze_paths.py) concentra las rutas. Los originales ya comprometidos en `documents/`, `reference/risk/P06/`, `reference/risk/P07/` y `stream/<generación>/<topic>/` se conservan con su URI original para relectura. Cambiar una ruta registrada invalidaría la relación entre los manifiestos y sus objetos. La convención se aplica a nuevas escrituras. Una reproducción técnica se mantiene en el espacio separado `replay/`.

`make contracts` verifica los identificadores estáticos del registro de DAG, los servicios y las relaciones SQL de migraciones. `make test-naming` consulta las tres áreas Iceberg en Polaris y audita las rutas registradas en Bronze con el rol de ingesta en modo de lectura. El resultado cuenta por separado publicaciones, filas históricas y entregas Kafka de formato vigente (`current`) y anterior (`legacy`). Los tópicos sin entregas no figuran en el inventario. Las pruebas unitarias cubren los 13 tópicos declarados. La revisión funcional del nombre y del grano sigue siendo necesaria para cada nuevo conjunto.

La convención local combina el [patrón de capas medallion](https://docs.databricks.com/aws/en/lakehouse/medallion), los [prefijos de objetos S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-keys.html), las [reglas de identificadores de PostgreSQL](https://www.postgresql.org/docs/current/sql-syntax-lexical.html) y [PEP 8 para Python](https://peps.python.org/pep-0008/). Los nombres de dominios y los prefijos dimensionales pertenecen al contrato del proyecto.

Tras procesar la semilla, `make test-bronze` relee desde RustFS los manifiestos comprometidos, las páginas de MongoDB y autorizaciones, los objetos históricos y las entregas de ventanas cerradas. Comprueba las huellas y las posiciones, sin publicar ni confirmar entregas.

### Relojes y retención en Kafka

Flink calcula las ventanas con `occurred_at` del evento. En los cinco tópicos `risk.*` el inicializador configura [`message.timestamp.type=LogAppendTime`](https://kafka.apache.org/44/configuration/topic-configs/#message.timestamp.type). Así se conserva la fecha de negocio en el contenido y la retención de las nuevas entregas comienza cuando Kafka las recibe. En tópicos existentes se cambia únicamente esa propiedad y se vuelve a consultar la configuración. Esto no recupera segmentos que Kafka ya haya eliminado. Spark conserva `failOnDataLoss=true`. Si falta un offset, cotejar la partición con las entregas registradas, los objetos y el checkpoint antes de decidir una recuperación.

`make test-topics` valida el inventario, las particiones y las políticas de los 22 tópicos. `make test-streaming` lo ejecuta antes del ensayo de ventanas. En un arranque aislado se comprueba además la llegada a Bronze de señales de velocidad y decisiones para el volumen de pagos de la semilla, junto con correlaciones y métricas provisionales. Una decisión `PENDING_MODEL` deja constancia de que falta un modelo aprobado.

## Arquitectura del laboratorio

```mermaid
flowchart LR
    Sources[PostgreSQL · MongoDB · Kafka · REST · SFTP] --> B[Bronze en RustFS]
    B --> S[Silver]
    S --> G[Gold]
    G --> Semantic[Consumo semántico]
    G --> ML[Modelos]
    A[Airflow y SDK] -.-> B
    A -.-> S
    A -.-> G
    OM[OpenMetadata] -.-> S
    OM -.-> G
    A -.-> Metrics[Grafana y telemetría]
```

P30 observa la llegada por SFTP. P01 protege los originales y P02/P03 procesan comisiones y ajustes. Spark combina las entradas con maestros, autorizaciones, pagos y disputas en Silver. P15 concilia por fecha y moneda. P16 construye la versión Gold. G01–G04 verifican inventario, linaje, resultados de calidad y contratos en OpenMetadata. P26 verifica el corte y registra la obligación de entrega. P17 entrega por SFTP. P28 y P29 validan y publican la versión semántica. Una diferencia de versiones detiene la publicación.

## Operación de los flujos en Compose

El [grafo publicado](.validation/implementacion-v2.13/grafo.md) enumera las tareas y sus dependencias, el pool, la cola, la programación y las etiquetas de cada DAG. En la UI de Airflow filtrar, por ejemplo, por `mesh_silver`, `engine:spark` o `mode:control`. Los motores supervisados también tienen etiqueta.

| Objetivo | Alcance y condiciones |
|---|---|
| `make demo-ingestion` | Con la semilla inicial y avisos nuevos recorre la recepción y mantiene P31 y C02 activos hasta cerrar las ventanas de pagos y reconciliar los cinco flujos CDC. La espera de la primera ventana puede durar 30 minutos desde el primer registro del flujo. Con un laboratorio ya consumido, usar `make demo` para la parte repetible. |
| `make demo-medallion` | Requiere los cortes de Bronze y la reconciliación de CDC. P09, P10, P14, P11 y P27 preparan Silver. P15 y P16 preparan Gold. Tras G01–G04, P26 publica y P17, P28 y P29 consumen. Escribe en el SFTP local del laboratorio. |
| `make demo-streaming` | Comprueba los motores, ensaya P13 y solicita la reconciliación de señales y métricas. Los procesos continuos viven fuera del worker de Airflow. |
| `make demo-ml` | Requiere Gold certificado. Lee el histórico de riesgo con `risk_history=true`, congela el conjunto M01 y solicita tres entrenamientos y su validación. Cada nueva solicitud produce candidatos nuevos. M06 requiere decisión independiente. |
| `make test-activation` | Inicia un PostgreSQL temporal sin red y comprueba permisos, evidencia de catálogo y generación obsoleta. |
| `make test-streaming` | Inyecta fallos en una transacción con rollback, con PostgreSQL real y simuladores del objeto almacenado y del broker. |
| `make test-alerts` | Prueba las consultas de los nueve tableros y busca una pareja de avisos de fallo y recuperación ya capturados por Mailpit. |
| `make validate-mode MODE=compose` | Revisa el entorno que ya está levantado, las ruedas de Python, las pruebas locales, Airflow, Prometheus, Grafana y las consultas de la versión activa. |
| `make report-airflow test-graph report-g0` | Regenera el estado de los DAG, el grafo y el índice de informes. |

La consola de [Grafana](http://127.0.0.1:3000) usa PostgreSQL de operaciones y Prometheus. Las plantillas iniciales son editables. Los despliegues sólo actualizan automáticamente la plantilla original sin editar. [Mailpit](http://127.0.0.1:8025) captura los mensajes de Grafana dentro de la red de laboratorio. El valor de `EDEP_ALERT_TO` se toma del `.env` privado al crear el contacto. Cambios posteriores de ese contacto se administran en Grafana. Mantener el SMTP apuntando a `mailpit:1025`. El [catálogo de OpenMetadata](http://127.0.0.1:8585) contiene los servicios `edep_lake` y `edep_ml`.

### Cortes incrementales y recuperación

Silver conserva la vigencia de clientes y comercios en `customer_history` y `merchant_history` mediante intervalos con inicio inclusivo y fin exclusivo (`valid_from <= t < valid_to`). La última fila tiene `valid_to IS NULL`. Una baja cierra la vigencia sin convertir el registro eliminado en una referencia activa. `entity_key_map` enlaza identificadores explícitos de las fuentes. Los lotes sintéticos anteriores a V0003 carecen de fecha efectiva. Para su versión inicial se usa el primer día del calendario de tipos de cambio del corte. El ingreso desconocido queda nulo. Las reglas de validación registran la referencia y la huella del rechazo en `control.silver_rejection` y bloquean el corte.

El [escritor Iceberg](pipelines/src/pe/axiz/pipelines/jobs/spark/incremental.py) requiere entradas completas congeladas. Compara por grano y contenido, escribe únicamente las diferencias y contrasta el resultado con la reconstrucción completa. Repetir una entrada idéntica conserva el snapshot. El cálculo sigue leyendo el corte completo. Las liquidaciones usan el escritor protegido de P11. `make test-incremental` ejecuta la prueba local y un replay con estado usando el entorno Spark de modo host.

Las autorizaciones del simulador y su evento se insertan juntos en PostgreSQL. El publicador bloquea los eventos pendientes, confirma el lote Kafka con su recibo y marca los eventos enviados. Un reintento tras perder la respuesta al commit comprueba primero el recibo con `read_committed`. El WAL conserva su ruta independiente. `make test-source` prueba la reversión y la recuperación del lote.

### Mantenimiento del laboratorio

P21 y P22 congelan el mismo corte de pagos. P23 y P25 comparan la lectura de Iceberg, Delta y Parquet. P24 inspecciona el inventario sin cambiar datos por defecto. Para ejercitar la compactación, disparar `lakehouse_table_maintenance` con `{"operation":"compact","experiment":"<uuid común de P21 y P22>"}`. Usar el UUID del experimento, disponible en `ops_reporting.experiments`. P24 sólo trabaja con tablas y objetos nuevos en `lab` y `format-lab/runs/`. Verifica la versión protegida y su predecesora en los dos formatos, compacta copias y comprueba la huella antes y después. La evaluación de VACUUM conserva siete días y funciona en simulación. La retención de snapshots protegidos es obligatoria. Consultar `ops_reporting.operations` por `P24_ICEBERG` y `P24_DELTA`.

### Comparación de los motores

P13 verifica el replay desde Bronze y contrasta el resultado de la deduplicación con estado y las ventanas de un minuto con un oráculo independiente. Cada ejecución tiene checkpoints y ficheros propios en `format-lab`. El [cruce de eventos](pipelines/src/pe/axiz/pipelines/jobs/spark/correlation.py) toma hasta doce ventanas cerradas y 50.000 posiciones por flujo, deduplica por identidad, enlaza autorización y pago por moneda y clave, y admite pagos entre cero y cinco minutos después de la autorización. Los dos flujos usan una marca de agua de 20 segundos. P13 escribe en modo append en una tabla Iceberg por ensayo bajo `lake.lab` y verifica el snapshot contra el resultado por lotes.

Para validar la comparación completa en Airflow, usar `.venv-platform/bin/python -m scripts.benchmark_review <uuid>` con el identificador del informe de cinco modalidades. P13 contrasta los tres ensayos de cada motor, guarda las huellas y rechaza un segundo informe diferente bajo el mismo identificador.

El [ensayo Kafka independiente](scripts/stream_benchmark.py) usa Docker, Java 17, los entornos Conda `edep-spark` y `edep-flink` del modo host y la instalación de pruebas `.venv-g0`. Ejecutar `make prepare-rtm` y después `make test-stream-benchmark`. Cada motor recibe un broker temporal ligado a loopback. No se conecta a los tópicos de desarrollo.

El [runtime aislado](infrastructure/rtm.lock) fija PySpark 4.3.0 y sus conectores para comparar los disparadores microbatch y [Real-time Mode](https://spark.apache.org/docs/4.3.0/streaming/real-time-mode.html). El motor financiero conserva su versión y sus JAR. RTM utiliza `realTime` de 15 segundos, salida `update` y una proyección sin estado. El ensayo registra 120 identidades y seis reentregas por ronda, el tiempo UTC de envío, ACK y primera lectura, los percentiles y el rendimiento. Con menos de mil observaciones el P99 se deja nulo. La comparación con estado usa tiempo virtual, watermark de 20 segundos, una ventana de un minuto por moneda y deduplicación antes de sumar centavos. Las revisiones intermedias se sustituyen. Los informes locales se guardan en `artifacts/reports/stream-benchmark/`.

### Consultas con una versión explícita

Desde la raíz consultar primero `describe` y usar el identificador `semantic_release_id` de la versión devuelta. La fecha final se excluye. La consulta acepta nombres de métricas y dimensiones del contrato.

```bash
.venv/bin/python -m scripts.semantic describe
.venv/bin/python -m scripts.semantic metrics
.venv/bin/python -m scripts.semantic dimensions --metric captured_payment_volume
.venv/bin/python -m scripts.semantic query --metric captured_payment_volume \
  --start 2026-01-01 --end 2026-01-31 --release "$SEMANTIC_RELEASE_ID"
.venv/bin/python -m scripts.semantic verify
```

El cliente ejecuta la lectura en el worker con `semantic_reader`. El límite es de 1.000 filas y 366 días. Una versión sustituida obliga a resolver de nuevo el contexto. El campo de madurez de las disputas aún requiere validación de cohortes.

### Decisión sobre candidatos y ejecución de M06

El validador independiente revisa el resultado de M05, el contrato y la ficha de OpenMetadata. Sólo se puede activar una validación técnica `APPROVED` con una aprobación registrada por un actor distinto del entrenador. El validador debe introducir su clave en la terminal. El comando se ejecuta con una imagen de la plataforma, en la red del proyecto y sin montar secretos administrativos.

```bash
docker run --rm -it --network edep_data-net --entrypoint python edep-platform:0.1.0 \
  -m scripts.approve_model --compose --candidate "$CANDIDATE_ID" \
  --validation "$VALIDATION_ID" --expected-generation "$GENERATION" --reason "$REASON"
```

Para la primera versión la generación esperada es cero. Activar el DAG `ml_model_publication` desde la UI con el objeto JSON `{"approval_id":"UUID de la decisión"}`. El identificador de la aprobación no es el del candidato. M06 verifica las referencias de catálogo, el artefacto y la generación. Un cambio concurrente impide aplicar la orden obsoleta. Una reversión requiere una nueva autorización para una versión elegible. Si no hay modelo activo, las ramas de puntuación y evaluación quedan omitidas y las señales operacionales conservan `PENDING_MODEL`.

F01 comprueba la aprobación y la firma del artefacto antes de iniciar una generación con modelo. El [índice de predicciones](infrastructure/init/migrations/platform_control/V0033__prediction_index.sql) separa las entregas de Kafka de la identidad de negocio. En tiempo real compara la dispersión acumulada con una tolerancia absoluta de 10⁻⁹. Una discrepancia de decisión, procedencia o puntuación fuera de tolerancia impide considerar elegible la predicción. Consultar `ops_reporting.prediction_coverage`. Con los entornos Spark, Flink y ML instalados, `make test-flink-control test-flink-scoring` comprueba la recuperación y contrasta el cálculo con scikit-learn en una muestra independiente.

La inferencia de M07 acepta un corte histórico explícito `{"business_date":"2025-09-04"}` del conjunto sintético. M08 y M09 aceptan `as_of` en formato ISO con zona horaria. Para evaluar usar semanas ya maduras con predicciones publicadas. Insuficiencia de muestras es un resultado de datos. Un error de ejecución se investiga en el log de la tarea.

### Control de versiones semánticas

La CLI admite los contratos revisados que corresponden a la versión instalada. El plan informa diferencias por vista y métrica. Las fórmulas se identifican por hash. Cambiar una firma o una expresión requiere revisión y una nueva versión del código. La importación crea un archivo nuevo sin sustituir el original. Desde la raíz se puede comprobar el ciclo con un directorio vacío.

```bash
mkdir -p artifacts/semantic
make semantic-author ARGS="export --output artifacts/semantic/payments.json"
make semantic-author ARGS="validate --file artifacts/semantic/payments.json"
make semantic-author ARGS="plan --file artifacts/semantic/payments.json"
make semantic-author ARGS="import --file artifacts/semantic/payments.json --output artifacts/semantic/verified.json"
make semantic-author ARGS="test"
```

Para publicar el contrato revisado se usa `make semantic-author ARGS="publish --file artifacts/semantic/verified.json"`. La orden solicita P28 y P29 mediante la API de Airflow. El rol lector se mantiene separado. Para rollback se requiere una versión anterior ya certificada. Ejecutar `make semantic-author ARGS="rollback --expected $ACTIVE_ID --target $PRIOR_ID --reason 'Recuperar la versión revisada' "` sólo con la orden de cambio correspondiente. P29 bloquea los dos punteros, comprueba firmas, linaje y cardinalidades y registra el cambio en `ops.semantic_rollback`. Tras el commit, comprobar el acuse del catálogo y las consultas de regresión.

### Validación operativa y recuperación

| Prueba | Qué demuestra |
|---|---|
| `make test-retention` | Comprueba P19 con PostgreSQL y RustFS temporales. Simula la antigüedad de un residuo de Parquet, ensaya el borrado condicional y comprueba que conserve el manifest y el resto del experimento. |
| `make test-restore` | Exporta snapshots lógicos de control, warehouse, Polaris y source. Restaura por tubería en PostgreSQL temporal sin red, compara conteos y huellas de todas las tablas y lee el contexto semántico. Cada base tiene su propio corte. El ensayo no incluye objetos S3, secretos ni checkpoints. |
| `make test-format-recovery` | Usa un experimento nuevo con Spark. Interrumpe el proceso después de los cambios en Iceberg y Delta y antes del recibo. Otro driver comprueba las versiones históricas y la huella final. Si no puede determinar el estado queda bloqueado por `COMMIT_UNKNOWN`. |
| `make test-broker-replay` | Relee particiones sin confirmar offsets. Compara las claves, valores y cabeceras con Bronze, incluidos valores nulos. Si venció la retención, informa `archive_only` y termina con estado parcial. Conservar el ledger y los checkpoints. |
| `make report-models` | M08 informa el desempeño de cohortes maduras. M09 mide PSI y KS agrupado sobre features y score. M10 sincroniza las fichas de cada versión y confirma el resultado mediante lectura del catálogo. Las cohortes insuficientes conservan su estado. |

G03 registra DQ-PPT-01 a DQ-PPT-16 en las columnas de `silver.payments` y `silver.terminals`. Las bandas de importes y de dispersión corresponden al generador base de 5 a 1500 por moneda. La regla local de Haversine usa un radio de 500 metros y una cuadrícula sintética. P26 relee los controles y comprueba que correspondan al snapshot que intenta publicar.

G04 solicita la aplicación nativa [Data Insights](http://127.0.0.1:8585/data-insights). Los objetivos de descripción y propiedad son del 100 % y vencen a los 365 días de su creación. Revisarlos antes del vencimiento. La cuenta publicadora tiene permiso de ejecución condicionado a la propiedad de la aplicación. El informe global de OpenMetadata y el inventario financiero de 25 tablas tienen denominadores independientes. G6 comprueba ambos y la configuración de actividad. La comprobación ampliada de las 45 tablas declaradas se ejecuta con `make test-catalog` después de cargar también historia de riesgo y semántica.

## Comprobaciones locales

Usar Linux, Bash, Make, ShellCheck y un entorno de desarrollo con Python 3.12. [requirements-dev.txt](requirements-dev.txt) contiene las herramientas locales. [locks](locks) separa las dependencias de Airflow, plataforma, ML, conectores, lectura analítica, criptografía y Spark.

Para un entorno nuevo con acceso a paquetes, ejecutar desde la raíz del repositorio.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r locks/requirements-dev.lock
make install-dev
make check
make wheel
make smoke-analytics
make fixture-sftp
```

Si el SDK ya está instalado en `.venv`, se puede empezar por `make check`. Para usar otro intérprete, indicar `PYTHON=/ruta/al/python`. El SDK y los simuladores se construyen desde directorios locales con `--no-index` en `artifacts/wheels/` junto con el archivo `SHA256SUMS`. El namespace `pe.axiz` permite instalar los paquetes del proyecto por separado.

| Objetivo | Qué verifica |
|---|---|
| `make check` | Matriz y resumen, política SFTP, Ruff, tipos del SDK, Bash, ShellCheck, pruebas unitarias y coherencia de dependencias |
| `make smoke-analytics` | Lectura real de Parquet con DuckDB y precisión de los totales por moneda en un directorio temporal |
| `make smoke-ml ML_PYTHON=/ruta/al/python` | Entrenamiento y calibración en tramos separados, restauración con skops, paridad y rechazo de un archivo truncado |
| `make fixture-sftp` | Generación y verificación local del archivo de prueba de 8 MiB |
| `make smoke-tink` | Cifrado del original y del campo sensible, verificación hasta EOF y lectura de dos versiones desde un segundo entorno |
| `make smoke-custody` | Migración y recuperación en PostgreSQL, rotación de claves, montajes Docker y peticiones a FastAPI con auditoría SQL |
| `make test-flink-control` | F01 con PostgreSQL 16 sin red y respuestas simuladas de Flink. Reintentos, expiración de la reserva, autorización, restauración y avance del checkpoint de P12 |
| `make test-interfaces` | Dos páginas de tipos de cambio, protección de Variables y lectura de DAG, ejecuciones, tareas, activos y eventos por el usuario de observación |
| `make report-release` | Relación entre el corte Silver, la publicación activa Gold, su versión semántica, evidencia de gobierno y entrega registrada por P17 |

El runtime de ML usa el [lock de paquetes con hashes](locks/requirements-ml.lock) en `artifacts/ml-deps`. La prueba sintética de calibración es independiente del registro de modelos. Ejecutar `make test-models` con los entornos de prueba preparados y `make test-activation` para validar los permisos y la concurrencia optimista en PostgreSQL aislado.

### Preparación del modo host

En Fedora WSL x86_64 con Conda, seleccionar con `JAVA_HOME` el JDK 17 que corresponderá a los ejecutores Spark. Ejecutar `make host-env` y `make preflight MODE=host`. Los seis archivos de [environments](environments) declaran el entorno base y los grupos de dependencias. El instalador usa [el lock de Conda](locks/conda-linux-64.lock), las versiones de Airflow resueltas con las restricciones identificadas en [su entrada](locks/requirements-airflow.in) y los hashes de los paquetes Python. Comprueba la instalación con `pip check` e importaciones en cada prefijo de `artifacts/conda/envs/edep-*`. Usar, por ejemplo, `conda run -p "$PWD/artifacts/conda/envs/edep-spark" python -c 'import pyspark; print(pyspark.__version__)'`.

Esta preparación puede coexistir con Compose. La ejecución completa en host requiere detener antes la modalidad Compose, verificar el aislamiento de las interfaces del host y completar el arranque supervisado de aplicaciones. La prueba de instalación de Conda deja pendiente esa ejecución integral.

Con Bubblewrap y nftables disponibles, `make test-host` comprueba las importaciones de los once procesos en sus entornos. Con el laboratorio de desarrollo detenido y usando un proyecto independiente, ejecutar `make start-host-infra` en una terminal y esperar a que la infraestructura esté disponible. En otra terminal, `make run-host` inicia las aplicaciones bajo supervisión. Mantener ambas abiertas. El supervisor instala una tabla temporal de nftables mediante root de WSL o sudo sin interacción. Sólo permite el acceso desde loopback y desde las direcciones de Prometheus al puerto 8000 y de Spark a los puertos 39001 y 39002. En WSL, el supervisor mantiene un lector limitado a esa tabla. Vuelve a consultar las reglas cada ronda y detiene los procesos ante cambios o pérdida de verificación. La tabla se retira al salir del supervisor. Los alias de red se montan en los procesos locales sin editar el archivo de hosts del sistema.

Consultar `make status MODE=host` y `make routes MODE=host` antes de ejecutar `make demo MODE=host`. Para detener un entorno persistente, completar primero F01 y verificar los savepoints. Después ejecutar `make stop-host`. Conservar los registros privados en `artifacts/host/`. Con el entorno iniciado, `make test-host-spark` verifica dos particiones de 5.000 valores con devolución de resultados al driver local. El comando `make report-models` resume M08 y M09 por separado con los estados registrados por los modelos.

### Ejemplos HTTP del laboratorio

`make test-interfaces` usa [scripts/interfaces.py](scripts/interfaces.py) para obtener el JWT de `observer` y preparar las cabeceras en archivos temporales privados. El script entrega cada cabecera a `curl` por la entrada estándar, deshabilita la configuración de usuario, evita proxies y elimina los archivos al salir. Comprueba dos páginas de `GET /v1/fx-rates?limit=2` y la identidad de la semilla. Espera HTTP 401 sin autenticación en la fuente y HTTP 403 al consultar Variables con el observador. Para probar disponibilidad sin credenciales usar `curl -q --noproxy '*' --fail --silent --show-error http://127.0.0.1:8000/health/ready`.

El mismo comando genera `infrastructure/requests/airflow/settlements-ingestion.json` desde la [plantilla](infrastructure/requests/airflow/settlements-ingestion.template.json) con un identificador único y una fecha del escenario activo. El cuerpo ilustra el POST a `/api/v2/dags/settlements_ingestion/dagRuns`. La prueba usa una ejecución exitosa existente para comprobar el estado y las tareas. El alta de una ejecución requiere permisos adicionales. La demo de P01 usa el disparo por evento.

## Diagnóstico de G0

Ejecutar `make report-g0` para regenerar el [índice local de evidencias](artifacts/reports/g0.md). El índice distingue los diagnósticos por modalidad, los ensayos técnicos y los informes JUnit. Los resultados de ejecuciones anteriores conservan su fecha y su alcance.

Las [imágenes externas](infrastructure/images.lock.yaml) y [etiquetas de G0](infrastructure/versions.lock.env) cubren los servicios ensayados hasta ahora en Linux amd64. `make check` detecta cambios de digest y versiones divergentes en los Dockerfiles y fragmentos de Compose. Los ensayos crean proyectos desechables. El [Compose principal](infrastructure/compose.yaml) se valida por separado con los 36 contenedores.

```bash
make preflight MODE=compose
make preflight MODE=host
```

Cada ejecución escribe un informe independiente en `artifacts/evidence/G0/`. El diagnóstico requiere Docker Engine accesible en ambos modos y Conda en modo host. El código de salida 2 indica un bloqueo de la plataforma completa. La prueba aislada de Airflow se puede ejecutar desde su propio Compose. Si Docker es inaccesible, comprobar `docker info` y la integración de la distribución WSL con el motor elegido. La memoria visible en WSL puede diferir de la asignada al daemon.

La estimación de los servicios parte de 22,5 GiB, más el margen del host y los picos. La aceptación requiere medir todos los servicios juntos. Conservar los modos A y B separados y la misma cobertura en ambos.

## Integración de Airflow, SFTP y Spark Standalone

Con Docker Engine, Compose, OpenSSH Client y el entorno de desarrollo preparados, ejecutar desde la raíz.

```bash
make smoke-airflow
```

El ensayo construye la imagen del SDK y Airflow 3.4.1 con Python 3.12, genera un archivo sintético de 8 MiB, migra una base PostgreSQL 16 y valida los pools. Arranca la API, el procesador de DAGs, el scheduler, el triggerer y un worker Celery con Redis 7. El DAG lee dos veces el archivo en paralelo desde OpenSSH, comprueba la huella de cada lectura y mide el intervalo compartido. La ejecución falla si las lecturas se realizan en serie.

La segunda prueba envía [una aplicación PySpark](tests/performance/spark/standalone.py) desde el [worker de Airflow](infrastructure/images/airflow-worker-base/Dockerfile) a [Spark Standalone](infrastructure/compose/processing.yaml) en modo cliente. El driver utiliza los puertos internos 39001 y 39002. El [DAG de ensayo](tests/performance/airflow/g0_spark_standalone.py) usa la cola `spark` y un slot de `heavy_compute`. La tarea lanza `spark-submit` con una lista acotada de variables de entorno. Ambos ejecutores sincronizan las particiones mediante una barrera y procesan 5.000 enteros cada uno. El ensayo comprueba los nombres de ambos hosts, las sumas por partición y la versión de Python de cada proceso. La [imagen base](infrastructure/images/spark-base/Dockerfile) combina Spark 4.1.4 y Java 17 con Python 3.12.16 para coincidir con el driver.

El [Compose de integración](tests/integration/g0/compose.yaml) usa una red interna sin puertos publicados, credenciales de un solo ensayo y una clave de servidor obtenida del propio contenedor por el controlador. El acceso del lector se limita a SFTP de sólo lectura. El [controlador](scripts/g0_airflow.py) guarda el resultado en `artifacts/evidence/G0/<ejecución>/airflow-sftp.json` y retira sus contenedores y volúmenes al terminar. Cada ensayo tiene un nombre de proyecto aleatorio. El despliegue de la plataforma y sus volúmenes permanecen separados. Esta prueba aporta evidencia técnica para AT-68. La hora sostenida, el ensayo de saturación FT-24 y las mediciones de capacidad de la plataforma completa siguen pendientes.

Los digests de prueba figuran en el Compose de integración y su [Dockerfile](tests/integration/g0/Dockerfile). Para importar el DAG fuera de los contenedores se generó [un lock candidato](locks/requirements-airflow.lock) para Linux x86_64 y CPython 3.12, con 189 dependencias y hashes a partir de las [restricciones oficiales de Airflow](https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html). Esta versión actualiza el candidato 3.4.0 del diseño en el ensayo. La compatibilidad con el conjunto de motores debe confirmarse antes de fijar las versiones finales.

### Configuración y diagnóstico manual

[airflow.cfg](infrastructure/config/airflow/airflow.cfg) configura CeleryExecutor, las pausas iniciales y el paralelismo. [pools.json](infrastructure/config/airflow/pools.json) define una plaza de control, dos de E/S y una de cómputo pesado. Se aplica D-72 y §4.1 frente al ejemplo anterior de dos plazas de §14.5.

Con las migraciones completadas, `airflow-init` debe ejecutar [airflow-pools.sh](infrastructure/init/airflow-pools.sh) con la configuración efectiva del despliegue. El script usa la [interfaz de Airflow para importar y exportar pools](https://airflow.apache.org/docs/apache-airflow/stable/cli-and-env-variables-ref.html#pools) y compara los valores efectivos. El worker único debe atender las colas de §4.1.

El [DAG manual de prueba](tests/performance/airflow/g0_sftp_overlap.py) queda aislado del catálogo de negocio. Su ejecución requiere Airflow 3, el SDK instalado, el proveedor SFTP y el worker con las colas `file_transfer` y `python`.

Para reproducir la prueba manualmente en otro entorno aislado, seguir estos pasos. El objetivo de Make automatiza el procedimiento en Docker.

1. Cargar `artifacts/fixtures/g0/parallel.bin` en `/g0/parallel.bin` del servidor de laboratorio, fuera de las rutas de ingesta.
2. Configurar `sftp_source` como conexión de sólo lectura, con `host_key` fijada, `no_host_key_check=false` y `allow_host_key_change=false` según el [contrato del proveedor SFTP](https://airflow.apache.org/docs/apache-airflow-providers-sftp/stable/connections/sftp.html). Mantener las credenciales fuera del repositorio.
3. Cargar sólo en el entorno de prueba el DAG `g0_sftp_overlap` y ejecutarlo manualmente. Dos tareas independientes usan el [hook SFTP](https://airflow.apache.org/docs/apache-airflow-providers-sftp/stable/_api/airflow/providers/sftp/hooks/sftp/index.html). La tercera comprueba la intersección de los intervalos de lectura en nanosegundos. Dos lecturas en serie hacen fallar la prueba.

Las marcas monotónicas requieren el mismo worker. Las lecturas concurrentes comprueban el uso de dos plazas. La admisión de archivos tras un hueco de observación requiere dos lecturas sucesivas según §6.5.1.

## Interoperabilidad de tablas en G0

El [ensayo de formatos](scripts/g0_lakehouse.py) usa Spark local con dos hilos. Los clientes corren en Linux x86_64, fuera de Docker. El [Compose temporal](tests/integration/lakehouse/compose.yaml) publica en loopback los puertos 8181 de Polaris y 9000 de RustFS. Mantenerlos libres. Usar Docker, Compose, Python 3.12, uv y Java 17 con `JAVA_HOME` apuntando al JDK. Preparar el entorno antes del ensayo.

```bash
uv venv --python 3.12 .venv-spark
uv pip install --python .venv-spark/bin/python --require-hashes -r locks/requirements-spark.lock -r locks/requirements-analytics.lock
make lakehouse-deps
make smoke-lakehouse
```

La primera descarga incluye el SDK de Hadoop para S3A. Los [JARs](infrastructure/jars.lock) y las [extensiones de DuckDB](infrastructure/duckdb-extensions.lock) se validan por SHA-256 antes de levantar servicios. El ensayo falla si falta un binario o su contenido cambió. Las imágenes se identifican por digest. La sesión de Iceberg y la de Delta se ejecutan en JVM distintas.

| Componente del ensayo | Verificación |
|---|---|
| PostgreSQL 16 y Polaris 1.9.1 | Esquema privado `polaris_schema`, inicialización JDBC, OAuth2, roles REST separados y acceso denegado sin permisos |
| RustFS 1.0.7 | Buckets `lakehouse` y `format-lab` con sesiones STS de una hora. Una escritura del lector debe devolver `AccessDenied` |
| Spark 4.1.4 e Iceberg 1.12.0 | Tabla de formato v2, inserción, MERGE, DELETE, columna nullable, evolución de partición y lectura histórica |
| Delta 4.3.1 y Parquet | Tabla Delta sobre S3A, escritura con un solo driver, historial de versiones y materialización Parquet independiente |
| PyIceberg 0.12.0 y DuckDB 2.0.1 | Lectura REST de la tabla y sus snapshots. DuckDB también lee Delta y Parquet. Cada cliente escribe una tabla de laboratorio diferente |
| Recuperación | Reinicio de PostgreSQL y Polaris conservando sus volúmenes, comparación de snapshots y hashes y lectura desde Spark de ambas tablas de los clientes |

Los datos sintéticos pasan de `p1=10,25` y `p2=55,00` a `p1=11,25` y `p3=5,75` en una misma moneda. La comparación exige igualdad de claves, versiones, importes Decimal y cardinalidad. Cada ejecución genera `artifacts/evidence/G0/<ejecución>/lakehouse.json`. Los volúmenes privados se retiran después de las comprobaciones. El reinicio dentro del ensayo debe conservar los datos.

La prueba aporta evidencia técnica para AT-23, AT-24, AT-25 y AT-42. La aceptación integral requiere aún ejecutar los DAGs de negocio con el resto de la plataforma, en ambas modalidades. La elección de Delta sigue la [matriz de compatibilidad](https://docs.delta.io/releases/). La integración se apoya en la [guía de Polaris con RustFS](https://github.com/apache/polaris/tree/apache-polaris-1.9.1/site/content/guides/rustfs), la [configuración JDBC de Polaris](https://github.com/apache/polaris/tree/apache-polaris-1.9.1/site/content/guides/jdbc) y la [interfaz de catálogo de DuckDB](https://duckdb.org/docs/current/core_extensions/iceberg/catalogs).

## Cifrado de liquidaciones en G0

El [SDK de protección](platform/data-engineering-sdk/src/pe/axiz/data_engineering/security/crypto/) implementa las cuatro operaciones de CRY-SFTP-01. Preparar dos entornos Python 3.12 dedicados en Linux, con `/dev/shm` en tmpfs. El objetivo de Make reconstruye el wheel del SDK y lo instala localmente en ambos entornos antes del ensayo.

```bash
uv venv --python 3.12 .venv-g0
uv pip install --python .venv-g0/bin/python --require-hashes -r locks/requirements-airflow.lock -r locks/requirements-security.lock -r locks/requirements-object.lock -r locks/requirements-events.lock
uv venv --python 3.12 .venv-security
uv pip install --python .venv-security/bin/python --require-hashes -r locks/requirements-preview.lock
make smoke-tink
```

- P01 usa Streaming AEAD con `AES256_GCM_HKDF_1MB`. La captura calcula tamaño y SHA-256 del origen y entrega el resultado después del cierre del destino cifrado. El almacenamiento debe confirmar la carga y medir el objeto cifrado antes de comprometer el manifest.
- P11 procesa bloques de hasta 64 KiB en un candidato privado. Debe descartar el candidato completo si falla la lectura, el cierre o la comparación de la huella. La publicación sólo se permite tras verificar EOF y aprobar las reglas de negocio. El campo `beneficiary_account_ref` se protege con AEAD `AES256_GCM` antes de enviarlo a Spark.
- Los contextos autenticados usan JSON canónico UTF-8. El perfil, el contrato y la revisión se representan con cadenas. El [proveedor de claves](platform/data-engineering-sdk/src/pe/axiz/data_engineering/security/crypto/keysets.py) comprueba la autorización de alias y versión, propietario, permisos y huella SHA-256. La ausencia de una versión bloquea la lectura.

El [ensayo](tests/security/tink_g0.py) genera keysets efímeros en tmpfs con las API de Tink. El proceso lector recibe sólo la configuración de campo y compara el valor recuperado con el oráculo. Ambos procesos usan el mismo usuario Linux. El ensayo cubre separación lógica, sin probar aislamiento del sistema operativo, autorización HTTP ni auditoría del visor.

Los informes quedan en `artifacts/reports/tink.xml` y `artifacts/evidence/G0/<ejecución>/tink-*.json`. El máximo RSS corresponde al proceso completo de pytest. Las pruebas incluyen 64 MiB sintéticos, corrupción del último segmento, truncamiento, cambio de contexto, fallo de cierre, sustitución y pérdida de claves.

## Ingesta y controles de liquidaciones

Usar el entorno `.venv-g0` del apartado de cifrado, Docker Compose con soporte de `!override`, Linux y un usuario sin privilegios. Ejecutar de uno en uno los ensayos que levantan servicios. Comparten los puertos de loopback 8000 y 9000. Cada ejecución genera credenciales y volúmenes temporales y los retira al terminar.

| Comando | Qué comprueba |
|---|---|
| `make test-source` | Snapshot lógico temporal de PostgreSQL con cuatro lectores, cambios concurrentes, cursor compuesto, solapamiento, baja lógica y cierre del slot ante error |
| `make test-master-commit` | Rechazo de páginas o manifests inconsistentes, rollback del lote y reintento del commit |
| `make smoke-masters` | Ejecución programada y delta manual de [P06](pipelines/dags/ingestion/master_data_ingestion.py), con cuatro tablas de 4.000 filas |
| `make smoke-silver` | Requiere también `.venv-spark`, JARs y Java 17. Contrasta dos snapshots de liquidaciones protegidas en Iceberg y comprueba que se conserva el anterior ante un neto inválido |
| `make smoke-rest` | Airflow y Celery ejecutan [P08](pipelines/dags/ingestion/customer_fx_api_ingestion.py) con paginación, reintentos ante 429 y 500 y publicación conjunta de perfiles y tipos de cambio en Bronze |
| `make test-rest` | Autenticación, cursores, control de concurrencia, rollback y repetición sin duplicar efectos |
| `make smoke-settlements` | [P30](pipelines/dags/ingestion/sftp_arrival_discovery.py) sondea un servidor SFTP real. El ensayo configura la ruta por evento para verificar que el Asset inicia [P01](pipelines/dags/ingestion/settlements_ingestion.py). La política general sigue siendo híbrida |
| `make test-sftp` | Dos versiones con idéntico nombre, tamaño y mtime. Adelanta los tiempos de observación en la base aislada. Usa transporte, cifrado y objetos reales, y verifica la evaluación persistida del candidato |
| `make test-quality` | Apertura de CSV v2 hasta EOF, protección del campo, seis dimensiones, deduplicación y ajustes incluidos o posteriores con plazo de 31 días |
| `make smoke-events` | Kafka en KRaft, autenticación SASL, 16 tópicos, productor idempotente y lectura tras reinicio. Replica set MongoDB, permisos por rol, imágenes de cambios y paginación por fecha e identificador |

En P06 se usa una instancia de PostgreSQL distinta del metastore y de la base de control. El lector tiene permiso de replicación y SELECT sólo en los cuatro maestros. La carga inicial usa cuatro conexiones de lectura en una sola tarea con dos plazas de `light_io`. La carga incremental divide la lectura por tabla en tareas independientes. El conjunto de manifests y los cuatro cursores se confirman en una sola transacción de control. Los lotes de polling de clientes y comercios quedan separados de la autoridad CDC prevista.

En el [ensayo de Silver](scripts/lakehouse/silver.py) se envían por entrada estándar a Spark las dos liquidaciones protegidas aprobadas en PostgreSQL. Las demás entradas del join son sintéticas y acotadas. Se usa una tasa decimal de 0,01960784 con redondeo a dos decimales. El neto informado suma 310 PEN y el ajuste posterior de −10 afecta sólo al saldo vigente. El proceso de Spark conserva el ciphertext sin recibir claves. El catálogo Polaris y el almacén RustFS son efímeros y se levantan después de cerrar los servicios de la primera parte de la prueba.

El ensayo de P01 comprueba la ruta CSV protegida v2. El servidor limita al recolector a lectura. El worker recibe sólo la clave de original. Las observaciones, reservas, comprobaciones de generación y confirmaciones persisten en `platform_control`. La escritura en el almacén de objetos y el commit SQL son operaciones separadas. Los intentos se identifican por rutas únicas y se verifican antes de registrar la publicación.

El [plan de P11](pipelines/quality/dimensions/settlements_six.yaml) contiene ocho mediciones. Se separan la cobertura de celdas y claves, y la unicidad antes y después de deduplicar. El [registro de calidad](pipelines/src/pe/axiz/pipelines/jobs/python/processing/ledger.py) conserva el plan, cada resultado y los envíos pendientes de metadatos. Una aprobación local acredita sólo esos controles. La entrega a OpenMetadata y la publicación de Silver requieren confirmaciones independientes.

Los informes JUnit quedan en `artifacts/reports/`. Los ensayos de ingesta escriben evidencias por ejecución en `artifacts/evidence/G0/`. Los archivos `rest-bronze.json`, `p30-p01.json`, `sftp-revision.json`, `p11-iceberg.json`, `pg-cut.json` y `masters.json` describen recorridos distintos. Revisar el estado de cada ejecución antes de usarla como evidencia.

### Kafka y MongoDB en G0

El [fragmento de Compose](infrastructure/compose/events.yaml) mantiene los servicios en redes internas separadas. El [ensayo](scripts/g0_events.py) usa un puerto dinámico de loopback para MongoDB y `127.0.0.1:19092` para el cliente de Kafka. El listener de controlador se limita al loopback del broker. El listener de cliente usa SASL/PLAIN sin cifrado de transporte. Reservar esta configuración al laboratorio. El factor de replicación es uno.

MongoDB conserva el miembro `mongo-source:27017` de `rs0`. El ensayo autentica al escritor, al lector y al observador de cambios. Prueba dos actualizaciones rápidas y una baja con versiones anterior y posterior cuando corresponda. El [lector de P07](pipelines/src/pe/axiz/pipelines/jobs/python/ingestion/documents.py) conserva los bytes BSON por página y emplea una sesión de snapshot para que un cambio concurrente aparezca en el delta siguiente. El controlador de prueba utiliza conexión directa al único miembro por loopback.

La evidencia `events.json` corresponde a clientes nativos de Kafka y MongoDB. La publicación Bronze de P07 y Kafka Connect con Debezium se comprueban en el despliegue conjunto. Falta repetir esas pruebas en la modalidad de host.

### Catálogo de metadatos

`make smoke-metadata` requiere el entorno de G0, Compose y las dos imágenes de [metadata.yaml](infrastructure/compose/metadata.yaml). El [manifiesto de PostgreSQL de OpenMetadata 2.1.1](https://github.com/open-metadata/OpenMetadata/releases/download/2.1.1-release/docker-compose-postgres.yml) sirve de referencia para el servidor, el buscador y la migración. La prueba usa un PostgreSQL 16 temporal para la base `openmetadata_db`, ejecuta dos veces la migración y consulta la versión y el identificador de la clave pública de la API antes y después de reiniciar el servidor. El buscador sólo es accesible en la red interna de la prueba. El laboratorio no publica puertos de administración ni activa el cliente de orquestación de OpenMetadata.

El resultado se registra en `artifacts/evidence/G0/<ejecución>/metadata.json`. La migración de 2.1.1 emitió una advertencia por la clase `io.collate.service.apps.bundles.onboarding.CompletionEvaluator`. La migración repetida y las consultas de versión y claves pasaron. Quedan por verificar los conectores de ingesta, la publicación de pruebas de calidad y la navegación de linaje sobre los activos reales.

## Persistencia, recuperación y visor de liquidaciones

Con el entorno `.venv-g0` preparado en el apartado anterior, Docker y Compose disponibles, ejecutar `make smoke-custody`. La prueba instala los dos wheels locales en ese entorno. Cada escenario crea su propia instancia de PostgreSQL 16 en un puerto dinámico de loopback y usa una carpeta privada temporal bajo `.secrets/`. La preparación de las sondas usa el [lock de init](locks/requirements-init.lock). Las pruebas retiran sus proyectos, volúmenes y secretos al finalizar. No utilizar esos recursos temporales como respaldo.

El [ejecutor de migraciones](infrastructure/init/migrate.py) compara nombres, secuencia y SHA-256 de cada archivo con la tabla `platform_init.schema_version`. Un bloqueo transaccional por base serializa las migraciones. Para actualizar, añadir una nueva versión consecutiva en [migrations](infrastructure/init/migrations/). Una discrepancia exige recuperar la migración original. Una sentencia fallida revierte el conjunto pendiente. El ejecutor actual admite DDL transaccional. Hay migraciones para `platform_control`, `warehouse` y `source`.

### Operación de claves

El [módulo de platform-init](infrastructure/init/crypto.py) comprueba la identidad del proyecto, el estado de inicialización, el inventario y la huella de todas las versiones. El alta exige una comprobación explícita de almacenamiento vacío y ausencia de lotes y publicaciones previas. El ensayo de custodia usa un directorio temporal. Los ensayos de ingesta comprueban en RustFS los nueve buckets, versiones, marcadores de borrado y cargas multipart pendientes.

| Propósito | Archivo inicial del host | Montaje de lectura en el contenedor | Lectores |
|---|---|---|---|
| Original de Bronze | `.secrets/crypto/raw/settlements_raw.v0001.tink.json` | `/run/secrets/crypto/raw/` | Worker |
| Campo de beneficiario | `.secrets/crypto/field/settlements_field.v0001.tink.json` | `/run/secrets/crypto/field/` | Worker y visor |

El lanzador debe preparar los directorios con modo 0700 y archivos 0600 para el UID autorizado. En Compose, `CRYPTO_HOST_ROOT` es la ruta absoluta de `.secrets/crypto` del proyecto. El [fragmento de lectura](infrastructure/compose/crypto.yaml) exige directorios existentes. Aplicar el [fragmento de escritura](infrastructure/compose/crypto-write.yaml) sólo a la inicialización nueva o rotación de `platform-init`. En host, resolver las mismas rutas desde la raíz del proyecto. Compartir el usuario WSL limita el aislamiento entre procesos.

1. El primer arranque genera JSON oficiales de Tink y registra únicamente metadatos. La versión de custodia `v0001` es independiente del identificador interno de Tink. El reinicio valida los archivos existentes.
2. El operador conserva una copia protegida separada de los respaldos de datos y del ZIP. Los JSON contienen material secreto sin cifrado adicional. No subirlos a Git ni a un contexto de construcción.
3. Para rotar, indicar a `provision` el destino explícito `rotate_to="v0002"`. Repetir el destino activo sólo verifica el inventario. Conservar las versiones anteriores y sus referencias de retención para manifests, snapshots, cuarentenas, releases y respaldos.
4. Ante una pérdida o sustitución, detener las lecturas afectadas, recuperar el archivo original y verificar permisos y SHA-256 mediante el inicializador antes de habilitar el acceso. Una nueva versión no recupera datos históricos. El sistema de archivos y PostgreSQL no comparten transacción. Si una interrupción deja archivos fuera del registro, el inventario bloquea el reinicio hasta reconciliarlos bajo control del operador.

### Prueba del visor privado

El [router](simulators/src/pe/axiz/simulators/api/secure_preview/router.py) se prueba con `TestClient` en el origen de laboratorio `http://127.0.0.1:8000`. La aplicación `source-api` también monta el router en Uvicorn. Los ensayos de ingesta comprueban por HTTP que el visor espera una release. Queda integrar la certificación con P26 y P29. La prueba SQL crea una partición Gold sintética por release. El padre particionado carece de filas propias. La vista ordinaria `secure_preview.settlements_current` se limita a la versión activa certificada del modelo `payments`.

El [lector](simulators/src/pe/axiz/simulators/api/secure_preview/repository.py) adquiere el bloqueo compartido de publicación en una sesión dedicada antes de abrir el snapshot de sólo lectura. El publicador debe adquirir el bloqueo exclusivo sobre `hashtextextended('edep.semantic.release', 0)` antes del DDL y de activar el puntero. Una conexión independiente confirma la auditoría antes de devolver la referencia.

| Ruta | Comportamiento |
|---|---|
| `GET /lab/secure-preview` | HTTP Basic del visor, máscara, 25 filas por defecto y hasta 100. Cursores locales por usuario y versión, con vigencia de cinco minutos |
| `GET /lab/secure-preview/status` | Estado `READY`, `WAITING_RELEASE` o `BLOCKED` |
| `POST /lab/secure-preview/reveal` | Rol `preview_reveal`, propósito de laboratorio `RECONCILE`, JSON, origen exacto, token CSRF, versión y fila verificadas. Un fallo de auditoría bloquea la respuesta |

Las [pruebas](tests/integration/custody/scenarios.py) conservan los resultados en `artifacts/reports/custody.xml` y `artifacts/evidence/G0/<ejecución>/{custody,preview-sql}.json`. Las sondas de Docker verifican los montajes con el UID efectivo sobre Python 3.12. La validación final con las imágenes integradas, el navegador y los modos A y B sigue abierta.

## Gobierno de datos: alineamiento con DAMA-DMBOK y OpenMetadata

Esta matriz describe el alcance acordado y los límites observados en el laboratorio. DAMA-DMBOK sirve como referencia. En [OpenMetadata](http://127.0.0.1:8585) iniciar sesión y buscar el nombre completo del activo en Explore. Usar la pestaña indicada en cada fila. La API requiere autenticación. El lector de pruebas utiliza la identidad de publicación sin permisos de administración. Los motores de almacenamiento aplican sus propios permisos y el ledger de PostgreSQL determina la versión publicada.

| Área DAMA-DMBOK | Implementación en OpenMetadata | Ejecución y control externo | Demostración, tarea y criterios | Activo, evidencia y límites |
|---|---|---|---|---|
| Data Governance | Domains, Data Products, Owners, Teams, Roles/Policies, glossary, review/approval, tags, contracts, activity y Data Insights | PREC, RACI, decisión de certificación y control de releases. un propietario responsable por activo. | G04 · abrir dominio/producto y su owner, políticas y contrato. comprobar RACI y aprobación con evidencia. AT-148/149. G04 `sync_contracts` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.fct_payments) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.fct_payments) · `edep_lake.edep.gold.fct_payments`. Ficha, dominio y contrato. Revisión humana y RACI parcial. |
| Data Architecture | Catálogo de servicios, entidades, capas y Lineage. referencias a modelos/arquitectura | Diagrama medallón, mapa de fuentes y contratos, dependencias reales por API. no es herramienta de diseño de arquitectura. | G01/G02 · navegar del sistema fuente al dataset y su linaje Bronze→Silver→Gold→Semantic. contrastar diagrama y grafo real. AT-144/145. G02 `upsert_edges` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.mart_daily_payment_metrics) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.mart_daily_payment_metrics) · `edep_lake.edep.gold.mart_daily_payment_metrics`. Lineage desde pagos y autorizaciones. Falta parte del linaje de origen. |
| Data Modeling & Design | Schema, tipos, relaciones/constraints documentadas, términos, diccionario y contratos | Modelos canónicos y dimensionales, SCD2, pruebas de grain y claves, migraciones. | G01/G04 · abrir Schema y contrato de una entidad canónica Silver. validar claves, grain, SCD2 y diccionario. AT-144/145/149. G01 `ingest_inventory` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.authorizations) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.authorizations) · `edep_lake.edep.silver.authorizations`. Schema y tipo de clave. Historial SCD2 parcial. |
| Data Storage & Operations | Servicios, ubicación, formato, tamaño, snapshot/version, retención, ejecuciones y enlaces | RustFS, Polaris, PostgreSQL, backup/recovery y mantenimiento con Airflow. verificar retención/restore. | G01/G04 y DAGs de mantenimiento · inspeccionar ubicación, snapshot y referencias. comprobar recuperación y retención en los motores. AT-143/144. FT de recuperación aplicables. G01 `ingest_inventory` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.fct_settlements) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.fct_settlements) · `edep_lake.edep.gold.fct_settlements`. Descripción y snapshot. Recuperación integral pendiente. |
| Data Security | Classifications, Tags, Tiers, roles/policies de OM, auditoría de cambios, muestras restringidas | Grants PostgreSQL, RBAC Polaris, ACL storage/Kafka, masking. probar acceso denegado en el motor y en OM. | G04 · probar cuenta permitida/denegada en Settings y una vista/dataset protegido. distinguir permisos de catálogo y del dato. AT-148/149. G04 `sync_contracts` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.cards) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.cards) · `edep_lake.edep.silver.cards`. Schema y clasificación de campos. Faltan pruebas de permisos en todos los motores. |
| Data Integration & Interoperability | Services, Pipelines, Executions, Lineage de activo/columna y contratos | Conectores, Spark, Kafka y OpenLineage. comparar motores y registrar resultados. | G02 · navegar pipeline y lineage de columnas entre fuentes, tablas y vistas. verificar dependencia y resultados de interoperabilidad. AT-144/145/149. G02 `upsert_edges` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.payments) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.payments) · `edep_lake.edep.silver.payments`. Lineage desde autorizaciones. OpenLineage parcial. |
| Document & Content Management | Containers, descripciones, versiones/referencias, propietarios, clasificación y evidencia | Archivos SFTP/RustFS y manifiestos. no DMS corporativo, sólo ciclo de contenido de la PoC. | G01/G04 · abrir un activo de almacenamiento/contenedor y manifest SFTP catalogado. verificar clasificación y evidencia de retención. AT-144/145. G01 `ingest_inventory` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.settlements) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.settlements) · `edep_lake.edep.silver.settlements`. Tabla receptora del contenido SFTP. Falta catálogo individual de los originales. |
| Reference & Master Data | Dominios, glosario, taxonomía, catálogo de entidades maestras y referencias, reglas de calidad | Silver canonical keys, crosswalk, catálogos moneda/estado/categoría, SCD2 y stewardship. no MDM server. | G01/G04 · abrir términos, contratos y entidades maestras/referencias. verificar crosswalk, integridad referencial y SCD2 en Silver. AT-145/149. G01 `ingest_inventory` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.merchants) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.merchants) · `edep_lake.edep.silver.merchants`. Claves y atributos del comercio. Faltan equivalencias y validación SCD2 completa. |
| Data Warehousing & BI | Tablas Gold, Data Products, métricas, vistas semánticas, Queries y lineage | PySpark/DuckDB, PostgreSQL marts/vistas y compiler. validar fórmulas y consumidor SQL. | G01/G02/G04 y P28/P29 · inspeccionar mart, métrica y vista semántica. ejecutar una consulta autorizada y reconciliar fórmula/resultado con oráculo. AT-144/145/149. SEM-01–18. G02 `upsert_edges` | [UI](http://127.0.0.1:8585/table/edep_pg.warehouse.semantic.payment_activity) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_pg.warehouse.semantic.payment_activity) · `edep_pg.warehouse.semantic.payment_activity`. Vista y linaje del mart, ejecutar make test-semantic-live. Faltan casos SEM. |
| Metadata Management | Explore/Search, Schema, Glossary, Custom Properties, Lineage, version history, Usage donde soportado | Ingestión SDK/CLI, contratos y mapeos, reconciliación de cobertura real. | G01/G02/G04 · buscar un activo y su esquema, glosario, propiedades y versiones. comprobar los tres tipos de metadatos y coverage. AT-144/145. G01 `ingest_inventory` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.gold.dim_currency) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.gold.dim_currency) · `edep_lake.edep.gold.dim_currency`. Schema, descripción y versiones. Glosario y propiedades incompletos. |
| Data Quality Management | Profiler, TestDefinition/TestCase/TestSuite, resultado e incidentes, Data Quality/Observability, métricas de cobertura | Ejecutar primero validators OM compatibles. checks de Spark/Python/DuckDB cuando sea necesario. gate, cuarentena y corrección. | G03 · abrir suite y TestCase, ejecutar pruebas nativas/externas, inspeccionar histórico e incidente, score y bloqueo de publicación. AT-146/147/150. FT-45. G03 `publish_results` | [UI](http://127.0.0.1:8585/table/edep_lake.edep.silver.settlements) · [API](http://127.0.0.1:8585/api/v1/tables/name/edep_lake.edep.silver.settlements) · `edep_lake.edep.silver.settlements`. Data Quality y resultados de los archivos. Gestión de incidentes parcial. |

Consultar el [grafo](.validation/implementacion-v2.13/grafo.md), las [ejecuciones](.validation/implementacion-v2.13/ejecuciones.md) y las [pruebas de gobierno](.validation/implementacion-v2.13/gobierno.md). Las tareas de G01–G04 publican las fichas y la calidad financiera. P28 y P29 mantienen el linaje y los contratos semánticos. M10 verifica los tres modelos. Los contratos de catálogo pueden permanecer en borrador aunque el ledger identifique una versión de datos certificada. Los enlaces UI permiten navegación desde el laboratorio. Las comprobaciones automatizadas de contenido utilizan la API.

### Comprobación de glosario, contratos y linaje

Con OpenMetadata activo y los datos financieros, históricos y vistas ya publicados, ejecutar `make test-catalog`. Esta comprobación de lectura usa `edep_publisher` y guarda un informe `catalog-bindings.json` en `artifacts/evidence/G0/`. Para incluir las once áreas DAMA y contrastar el grafo de Airflow, ejecutar `make test-governance` con toda la plataforma disponible.

En [OpenMetadata](http://127.0.0.1:8585) buscar `EdepFinanzas.TasaAprobacion` en Glossary. Seguir el término hasta `edep_lake.edep.gold.mart_daily_payment_metrics.authorization_approval_rate`. En Lineage revisar las entradas desde las autorizaciones y la salida hacia `edep_pg.warehouse.semantic.daily_payment_metrics.approval_rate`. En Schema comprobar la precisión y escala del contrato de consumo. El [inventario de asociaciones](pipelines/src/pe/axiz/pipelines/jobs/python/governance/bindings.py) distingue etiquetas directas, sugerencias de identificadores sintéticos y términos heredados. La API de tablas necesita `fields=columns,tags` para devolver etiquetas de columna.

El dominio `PagosEDEP` conserva la identidad de Payments. Los equipos `payments_data`, `merchant_data`, `finance_data` y `data_governance` son propietarios de laboratorio. El aprovisionamiento no añade personas ni concede roles a los equipos. Cada activo se vincula con un dominio y productos compatibles según el [mapa de responsables y productos](pipelines/src/pe/axiz/pipelines/jobs/python/governance/ownership.py). `Tier.Tier1` corresponde a las tablas del alcance con elementos críticos y `Tier.Tier2` al resto. Las etiquetas no otorgan acceso físico.

El alcance declarado comprende 25 tablas financieras, seis históricos de riesgo y 14 vistas entre candidatas y publicadas. G01 contrasta los snapshots financieros con Polaris. P26 verifica los manifiestos de riesgo y los snapshots de P09, P27 y P16. G02 comprueba los [pares de columnas](pipelines/src/pe/axiz/pipelines/jobs/python/governance/lineage.py) y G04 relee las relaciones financieras y los contratos. El informe distingue las brechas globales del resultado de estas comprobaciones. La certificación de gobierno, la aprobación humana, la extensión del perfilado, los incidentes y la cobertura de las fuentes originales requieren evidencia adicional.

G04 registra una prueba inmutable por candidato en `control.catalog_attestation`. Vincula ventanas y lotes a snapshots, mapeos de columnas, términos y responsables. P26 vuelve a leer el catálogo antes de activar Gold. `ops_reporting.quality_coverage` conserva seis filas por plan incluso si faltan resultados. `ops_reporting.quality_findings` distingue los fallos de la evaluación posterior que los corrige. Al migrar desde el cálculo anterior de vigencias, revisar `PYTHONPATH=pipelines/src .venv-g0/bin/python -m scripts.migrate_merchant_lineage` tras reconstruir Gold y actualizar G01. La opción `--apply` actualiza el vínculo de comercios y retira la dependencia antigua de pagos únicamente si coincide con el mapeo gestionado.

G03 ejecuta el [perfilado de liquidaciones, pagos y autorizaciones](pipelines/src/pe/axiz/pipelines/jobs/python/governance/profiling.py) en `heavy_compute` cuando existe un corte compatible. DuckDB lee por versión de Iceberg con `duckdb_reader` en Polaris y una sesión STS `profile_reader` con sólo `GetObject` en los prefijos `settlements/`, `payments/` y `authorizations/` bajo `lakehouse/silver/`. Al actualizar una instalación, ejecutar el aprovisionamiento habitual de `bootstrap`, `platform-init` y `ready` para generar el secreto y actualizar la política del publicador. La regla de edición de perfiles exige servicio `edep_lake`, capa Silver y uno de los términos Liquidación, Pago o Autorización. No habilita la edición de muestras.

El perfil se consulta en [OpenMetadata](http://127.0.0.1:8585/table/edep_lake.edep.silver.settlements). Usa la hora del commit y conserva el ID del snapshot en dos métricas enteras de 32 bits. Comprueba las filas, nulos y valores distintos de importe bruto, comisión, neto, moneda y fecha de negocio. Añade extremos y cuartiles de los tres importes, y días desde la última fecha de negocio hasta el commit UTC. Los cuartiles describen la columna y no deben usarse para comparar importes entre monedas. Los campos de cuenta, claves y cifrado quedan fuera de la proyección. Si hay reclasificaciones, discrepancias de contenido o cambios del corte se bloquea la evidencia. En pagos y autorizaciones se calculan agregados de monto, moneda y estado. Pagos incluye la fecha de negocio. G03 contabiliza tres perfiles completos además de los resultados de calidad. G04 y P26 vuelven a leer los tres y bloquean las discrepancias.

Cada caso de calidad en OpenMetadata identifica el riesgo, el control, los responsables y la consulta por `evaluation_id` en `ops_reporting.quality_traceability` de `platform_control`. El [registro de incidentes](infrastructure/init/migrations/platform_control/V0034__quality_incidents.sql) conserva la evaluación original. El grupo `quality_steward` registra responsable, impacto observado, severidad y compromiso en `control.incident_assignment`. El grupo `quality_owner` consigna causa, acción y resultado correctivo en `control.incident_resolution`. El cierre requiere otra identidad de sesión y la misma regla, fase, versión y fecha de negocio en un plan sucesor aprobado. Ambos grupos se crean sin login y sin miembros. Los datos de impacto y diagnóstico deben estar redactados sin valores sensibles.

Para actualizar un catálogo ya poblado tras aprovisionar el vocabulario y los equipos, `PYTHONPATH=pipelines/src .venv-g0/bin/python -m scripts.catalog_coverage --apply` modifica las etiquetas y asignaciones de los activos declarados. La operación verifica la versión antes de cada cambio. Si encuentra una asignación manual incompatible o una columna nueva, se detiene para revisar el contrato correspondiente. Volver a ejecutar `make test-catalog` para contrastar el resultado.

## Catálogo operativo de Airflow

El catálogo recoge los modos y motores del diseño, incluidos los supervisados y los ensayos. Cada fila enlaza al DAG local. El [informe de ejecuciones](.validation/implementacion-v2.13/ejecuciones.md) muestra el estado observado. Actualizar la tabla y las constantes de clasificación con `.venv/bin/python -m scripts.dag_catalog --write` antes de construir las imágenes.

<!-- catalog:start -->
| Código y DAG | Dominio y malla | Modo y motor | Disparador y capa | Finalidad |
|---|---|---|---|---|
| P01 [settlements_ingestion](http://127.0.0.1:8080/dags/settlements_ingestion) | settlement · mesh_ingestion | batch · python | asset-or-cron · bronze | SFTP sensor y archivos mapeados |
| P02 [fees_sftp_ingestion](http://127.0.0.1:8080/dags/fees_sftp_ingestion) | settlement · mesh_ingestion | batch · python | asset-or-cron · bronze | SFTP fees |
| P03 [adjustments_sftp_ingestion](http://127.0.0.1:8080/dags/adjustments_sftp_ingestion) | settlement · mesh_ingestion | batch · python | asset-or-cron · bronze | SFTP XLSX |
| P04 [authorizations_full_load](http://127.0.0.1:8080/dags/authorizations_full_load) | payments · mesh_ingestion | batch · python | manual · bronze | full snapshot |
| P05 [authorizations_incremental_load](http://127.0.0.1:8080/dags/authorizations_incremental_load) | payments · mesh_ingestion | incremental-batch · python | cron, backfill · bronze | cursor compuesto |
| P06 [master_data_ingestion](http://127.0.0.1:8080/dags/master_data_ingestion) | reference-data · mesh_ingestion | batch, incremental-batch · python | cron · bronze | fan-out maestros |
| P07 [disputes_ingestion](http://127.0.0.1:8080/dags/disputes_ingestion) | risk · mesh_ingestion | incremental-batch · python | cron · bronze | MongoDB delta |
| P08 [customer_fx_api_ingestion](http://127.0.0.1:8080/dags/customer_fx_api_ingestion) | reference-data · mesh_ingestion | incremental-batch · python | cron · bronze | REST paginada |
| P09 [reference_data_processing](http://127.0.0.1:8080/dags/reference_data_processing) | reference-data · mesh_silver | batch · python, spark | asset · silver | conformance/SCD2 |
| P10 [authorizations_silver](http://127.0.0.1:8080/dags/authorizations_silver) | payments · mesh_silver | incremental-batch · spark | asset · silver | MERGE autorizaciones |
| P11 [settlements_silver](http://127.0.0.1:8080/dags/settlements_silver) | settlement · mesh_silver | batch · spark | asset · silver | join liquidaciones |
| P12 [payments_stream_supervision](http://127.0.0.1:8080/dags/payments_stream_supervision) | payments · mesh_streaming | control · python, spark, flink | cron · cross-layer | supervisión de microbatch y streaming continuo |
| P13 [payments_replay](http://127.0.0.1:8080/dags/payments_replay) | payments · mesh_streaming | batch, microbatch, streaming, realtime, benchmark · python, spark, flink | manual · lab | AvailableNow y comparación de modos |
| P14 [payments_silver](http://127.0.0.1:8080/dags/payments_silver) | payments · mesh_silver, mesh_streaming | incremental-batch · spark | asset · silver | dedup/merge raw comprometido |
| P15 [financial_reconciliation](http://127.0.0.1:8080/dags/financial_reconciliation) | settlement · mesh_gold | batch · python, spark | asset · gold | conciliación |
| P16 [financial_gold_build](http://127.0.0.1:8080/dags/financial_gold_build) | payments · mesh_gold | batch, analytical-sql · spark, duckdb | asset · gold | dimensiones/hechos/marts |
| P17 [settlement_export](http://127.0.0.1:8080/dags/settlement_export) | settlement · mesh_gold | batch · python, postgresql | asset · gold | export SFTP |
| P18 [historical_reprocessing](http://127.0.0.1:8080/dags/historical_reprocessing) | operations · mesh_operations | batch, incremental-batch · python, spark | manual · cross-layer | reproceso |
| P19 [data_retention_maintenance](http://127.0.0.1:8080/dags/data_retention_maintenance) | operations · mesh_operations | maintenance · python | cron · cross-layer | retención |
| P20 [pipeline_recovery](http://127.0.0.1:8080/dags/pipeline_recovery) | operations · mesh_operations | control · python | cron · cross-layer | recovery |
| P21 [iceberg_table_lifecycle](http://127.0.0.1:8080/dags/iceberg_table_lifecycle) | operations · mesh_lakehouse | batch, maintenance · spark, pyiceberg | manual · lab | Iceberg lifecycle |
| P22 [delta_table_lifecycle](http://127.0.0.1:8080/dags/delta_table_lifecycle) | operations · mesh_lakehouse | batch · spark | manual · lab | Delta lifecycle |
| P23 [duckdb_analytics_validation](http://127.0.0.1:8080/dags/duckdb_analytics_validation) | operations · mesh_lakehouse | analytical-sql · duckdb, pyiceberg | manual · lab | interoperabilidad |
| P24 [lakehouse_table_maintenance](http://127.0.0.1:8080/dags/lakehouse_table_maintenance) | operations · mesh_lakehouse | maintenance · spark, pyiceberg | manual · lab | compactación |
| P25 [lakehouse_format_benchmark](http://127.0.0.1:8080/dags/lakehouse_format_benchmark) | operations · mesh_lakehouse | batch, analytical-sql, benchmark · spark, duckdb | manual · lab | benchmark formatos |
| P26 [gold_iceberg_publication](http://127.0.0.1:8080/dags/gold_iceberg_publication) | payments · mesh_gold | batch · spark, postgresql | asset · gold | publicación certificada |
| P27 [disputes_silver](http://127.0.0.1:8080/dags/disputes_silver) | risk · mesh_silver | incremental-batch · spark | asset · silver | disputas |
| P28 [semantic_model_build](http://127.0.0.1:8080/dags/semantic_model_build) | payments · mesh_semantic | analytical-sql · python, postgresql | asset · semantic | compiler y modelos |
| P29 [semantic_publication](http://127.0.0.1:8080/dags/semantic_publication) | payments · mesh_semantic | control, analytical-sql · python, postgresql | asset · semantic | release semántica |
| P30 [sftp_arrival_discovery](http://127.0.0.1:8080/dags/sftp_arrival_discovery) | settlement · mesh_ingestion | control · python | cron · bronze | polling SFTP autónomo, observaciones y Asset interno |
| P31 [kafka_event_dispatch](http://127.0.0.1:8080/dags/kafka_event_dispatch) | operations · mesh_streaming | control · python, kafka | kafka-event · bronze | AssetWatcher control |
| G01 [metadata_inventory](http://127.0.0.1:8080/dags/metadata_inventory) | governance · mesh_governance | control · python, openmetadata | cron, manual · cross-layer | inventario |
| G02 [metadata_lineage_sync](http://127.0.0.1:8080/dags/metadata_lineage_sync) | governance · mesh_governance | control · python, openmetadata, kafka | cron · cross-layer | linaje |
| G03 [metadata_quality_sync](http://127.0.0.1:8080/dags/metadata_quality_sync) | governance · mesh_governance | control, batch · python, openmetadata, spark, duckdb | cron · cross-layer | calidad |
| G04 [metadata_governance_sync](http://127.0.0.1:8080/dags/metadata_governance_sync) | governance · mesh_governance | control · python, openmetadata | cron, asset · cross-layer | gobierno |
| O01 [mesh_operations_control](http://127.0.0.1:8080/dags/mesh_operations_control) | operations · mesh_operations | control · python, postgresql | cron, manual · cross-layer | operación/alertas |
| M01 [ml_feature_build](http://127.0.0.1:8080/dags/ml_feature_build) | risk · mesh_ml | batch · spark, python | asset · gold | features/labels |
| M02 [credit_risk_training](http://127.0.0.1:8080/dags/credit_risk_training) | risk · mesh_ml | batch · python | manual · gold | fit crédito |
| M03 [transaction_fraud_training](http://127.0.0.1:8080/dags/transaction_fraud_training) | risk · mesh_ml | batch · python | manual · gold | fit fraude |
| M04 [merchant_risk_training](http://127.0.0.1:8080/dags/merchant_risk_training) | risk · mesh_ml | batch · python | manual · gold | fit comercio |
| M05 [ml_model_validation](http://127.0.0.1:8080/dags/ml_model_validation) | risk · mesh_ml | batch · python | asset · gold | validación candidato |
| M06 [ml_model_publication](http://127.0.0.1:8080/dags/ml_model_publication) | risk · mesh_ml | control · python, postgresql | manual · gold | aprobación publicación |
| M07 [ml_batch_inference](http://127.0.0.1:8080/dags/ml_batch_inference) | risk · mesh_ml | batch, incremental-batch · python, spark, postgresql | asset-or-cron · silver, gold | inferencia batch y reconciliar predicciones Flink mediante Silver certificada y Gold ML |
| M08 [ml_performance_evaluation](http://127.0.0.1:8080/dags/ml_performance_evaluation) | risk · mesh_ml | batch · python, postgresql | cron, manual, backfill · gold | evaluación semanal |
| M09 [ml_drift_monitoring](http://127.0.0.1:8080/dags/ml_drift_monitoring) | risk · mesh_ml | batch · python, postgresql | cron, manual · gold | drift diario |
| M10 [ml_governance_sync](http://127.0.0.1:8080/dags/ml_governance_sync) | risk · mesh_ml | control · python, openmetadata | asset-or-cron · cross-layer | gobierno ML |
| F01 [flink_operational_release](http://127.0.0.1:8080/dags/flink_operational_release) | risk · mesh_streaming | control, streaming, realtime · python, flink | manual · cross-layer | release de jobs continuos con estado |
| F02 [flink_operational_reconciliation](http://127.0.0.1:8080/dags/flink_operational_reconciliation) | risk · mesh_streaming | incremental-batch · spark, python | asset · silver | reconciliación salidas Flink |
| C01 [cdc_connector_control](http://127.0.0.1:8080/dags/cdc_connector_control) | operations · mesh_ingestion, mesh_streaming | control, streaming · python, kafka-connect, debezium | cron, manual · cross-layer | supervisar captura WAL/Change Streams, lifecycle de conectores |
| C02 [cdc_ingestion_reconciliation](http://127.0.0.1:8080/dags/cdc_ingestion_reconciliation) | operations · mesh_ingestion, mesh_streaming | incremental-batch, analytical-sql · python, spark, duckdb | asset-or-cron · bronze, silver | verificar CDC, snapshots y deltas, gate y comparación de estado |
<!-- catalog:end -->

## Capacidad y aceptación

El [módulo de medición](platform/data-engineering-sdk/src/pe/axiz/data_engineering/observability/capacity.py) recibe marcas en segundos sobre el mismo reloj. Calcula p95 y p99 por rango más próximo, recorta intervalos en los bordes y rechaza solapamientos imposibles. `control_plane` admite hasta el 70 %. `heavy_compute` debe quedar por debajo del 70 % entre cierres reales. Medir los sondeos exitosos de cada ruta incluyendo ambos extremos de la hora. La separación debe ser inferior a 150 segundos.

La [clasificación inicial](pipelines/config/processing_registry.yaml) contiene los 50 identificadores y nueve mallas previstos. La [matriz](pipelines/config/acceptance_matrix.yaml) conserva los escenarios y resultados esperados de §15. La primera comprobación y los prerrequisitos son una planificación común a los dos modos, ajustable al integrar los componentes. El cierre integral corresponde a G6. La tabla cuenta criterios planificados. Los resultados reales se registran por separado.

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

Tras modificar la matriz, regenerar la tabla con `.venv/bin/python -m scripts.acceptance --write`. El control `make contracts` detecta discrepancias.

### Retención de staging del laboratorio

P19 acepta una simulación con `{"scope":"P22_STAGING","experiment":"UUID_DEL_EXPERIMENTO"}`. Se limita a objetos `part-*.parquet` bajo `format-lab/runs/<experimento>/<escritura>/parquet/_temporary/`. La ruta se deriva del UUID de P22. Se descartan las referencias publicadas y los objetos de los últimos 90 días. El experimento también debe haber terminado hace más de 90 días y su manifest debe superar la verificación de integridad. Cada orden admite hasta cien objetos.

El operador revisa la fila de `control.operation_report` con el proceso P19 y el identificador de la simulación. Un administrador independiente registra en [staging_retention_approval](infrastructure/init/migrations/platform_control/V0036__staging_retention.sql) un UUID de aprobación, el experimento, el identificador del dry run, su `inventory_sha256` y una caducidad de hasta 24 horas. La segunda ejecución requiere el mismo experimento, `"dry_run": false` y `approval_id`. El proceso adquiere el bloqueo del escritor, verifica el inventario y vuelve a comprobar la ausencia de cada archivo tras el borrado condicional por ETag. La intención se confirma en PostgreSQL antes del primer borrado. Si el proceso se interrumpe se debe recuperar el mismo run de Airflow. Ese run conserva el inventario incluso al vencer la aprobación. El resultado distingue los borrados confirmados por el intento final de los objetos ya ausentes al recuperar. Si el manifiesto es anterior a la ruta determinista, contiene rutas temporales o hay más de cien residuos, la operación se detiene sin borrar. Las rutas de Delta, Iceberg, los checkpoints y los savepoints quedan fuera del alcance de esta política.

### Pruebas adicionales de gobierno, recuperación y modelos

`make validate-all` comprueba en cada modalidad el inventario de las 21 vistas autorizadas a Grafana. En una transacción que termina con rollback crea una vista nueva, verifica que no sea accesible, le concede un permiso sobrante y comprueba que la [política de lectura](infrastructure/init/grafana_readonly.sql) lo retire. La política se aplica también en cada arranque de platform-init.

Tras la publicación financiera se comparan las métricas con un [cálculo independiente](tests/integration/semantic/oracle.py) sobre pagos capturados. El controlador conserva el resultado en `independent.json` junto con la relectura de Kafka. Ejecuta después los pasos de historial de P09, P27, P16 y P26 sobre el Gold certificado. Con las tres tablas históricas Silver y las tres Gold visibles, `make demo-governance` ejecuta los controles de catálogo, linaje y las once áreas DAMA. El ensayo continúa con M01, dos ajustes de cada familia y la validación M05. Cada corrida debe generar un identificador propio. Se comparan población, entorno, umbral, decisión y métricas sobre un mismo corte. El tiempo de ejecución y los identificadores del artefacto se registran por separado. El proceso termina antes de la autorización independiente de M06.

El modo predeterminado conserva la semilla original. Para un proyecto nuevo de laboratorio, `SCENARIO=risk_stress_v1` permite ensayar una campaña de fraude sintético y `DATA_SCALE=small` aumenta la población de comercios. El escenario forma parte de la identidad del proyecto. Se conservan los hechos de entrada, la disponibilidad y la censura de la misma semilla. No se pueden trasladar resultados entre escenarios ni usar el holdout para recalibrar umbrales.

En la prueba de formatos se interrumpen los drivers de laboratorio, se reconcilian las escrituras y se reinicia únicamente el Polaris temporal. Se verifica que el catálogo conserve los metadatos y rechace un commit obsoleto y se leen los dos snapshots con PyIceberg usando el rol lector.

### Verificación de un candidato

1. Ejecutar `make candidate` después de actualizar los informes. Se generan un ZIP fuente reproducible, el manifiesto interno y su SHA-256 en `artifacts/release/`. La copia del diseño en el ZIP sustituye la dirección de correo personal. El manifiesto identifica también la huella del original.
2. Ejecutar `make verify-candidate`. En un directorio temporal se compara el paquete con las fuentes, se instala un entorno de desarrollo independiente, se ejecutan pruebas y se reconstruyen las tres wheels y las imágenes base. Las descargas en caché de JAR, extensiones y conectores se vuelven a verificar. Los informes de esta repetición quedan en `artifacts/reports/candidate/`.
3. Ejecutar `make acceptance-status` para registrar los 562 resultados exigidos en JSON y JUnit bajo `artifacts/evidence/G6/`. El comando termina con error si no hay evidencia completa. Con el laboratorio en ejecución informa el bloqueo de aislamiento. Para contrastar resultados de otra ejecución utilizar `.venv/bin/python -m scripts.qualification --evidence RUTA` con subdirectorios `compose` y `host`. Cada JSON de caso identifica modalidad, criterio, SHA-256 del candidato y estado. Un resultado satisfactorio requiere las rutas relativas y hashes de sus pruebas.

Para ensayar el arranque de una sola modalidad, disponer de las imágenes locales construidas para el candidato y liberar los puertos del laboratorio. Cuando el laboratorio esté en uso, gestionar la parada autorizada de ambos trabajos mediante F01 con savepoint, verificar los objetos y conservar los volúmenes al ejecutar `make stop`. Ejecutar `make test-isolated-compose` o `make test-isolated-host` desde la raíz. En host también se verifica un cálculo distribuido mediante `make test-host-spark` cuando el supervisor está activo. El ensayo extrae el ZIP verificado, genera credenciales y un proyecto temporal, arranca con volúmenes vacíos y guarda el resultado en `artifacts/evidence/G6/edep-test-*/`. Al finalizar retira los recursos de ese proyecto temporal. El ensayo valida el arranque con las imágenes locales, sin reconstruirlas desde el ZIP.

Para retomar el laboratorio, arrancar sus servicios y ejecutar las órdenes START autorizadas de F01 con la generación esperada. Tras una parada con savepoint, confirmar las rutas y el avance con `make report-recovery`. Si se pierde el JobManager, comprobar primero la ausencia de otros escritores y la integridad del último checkpoint completado por cada JobID. Reconciliar el registro con autorización para la generación afectada y ejecutar START por F01. Verificar con `make report-checkpoint-recovery`. Esta lectura contrasta el XCom de adquisición de F01 mediante el observador de Airflow, las autorizaciones y generaciones de PostgreSQL, el origen de recuperación del JobManager y un checkpoint posterior reciente. Requiere conservar los XCom de esas órdenes. El informe no inicia trabajos ni modifica las rutas. Repetir `make ready`, `make status` y `make test-naming` tras la recuperación. El controlador `make validate-all` requiere desarrollo detenido, las imágenes de `make bootstrap` y los entornos de `make host-env`. Reconstruye el candidato, comprueba las pruebas del paquete, ensaya primero host y después Compose por separado con ingesta, reconciliación CDC, Silver, Gold, G01–G04 y publicación semántica. Contrasta siete vistas con OpenMetadata y ocho indicadores por moneda en dos períodos contra los hechos Gold y SQL directo. Incluye seis solicitudes rechazadas y un denominador cero. Antes de la ingesta verifica que las vistas de ML estén vacías y que Grafana sólo pueda leer las 21 vistas operativas autorizadas. AT-179 comprueba los permisos y las imágenes previas y posteriores en colecciones vacías antes de cargar MongoDB. Después contrasta la configuración de Debezium, los avisos de licencia del plugin y las lecturas iniciales de las tres particiones por tópico con la fuente y Bronze, sin confirmar offsets. Conserva los resultados en `artifacts/evidence/G6/suite-*/results/`. El controlador todavía tiene cobertura parcial. Los casos sin prueba quedan en `NOT_RUN` y el comando devuelve un código distinto de cero. La certificación de la versión sigue pendiente. El objetivo `make release` repite los ensayos, exige los 562 resultados y las evidencias de carga de ambas escalas. Se detiene sin publicar si alguna prueba está pendiente. El controlador aún no genera todas esas evidencias.

## Pendiente para cerrar G0

Se han comprobado los inventarios de imágenes y dependencias y el arranque en Compose. Quedan por documentar las mediciones de capacidad sostenida, saturación y concurrencia Silver/Gold/ML, así como la repetición integral de ambas modalidades desde una instalación limpia.
