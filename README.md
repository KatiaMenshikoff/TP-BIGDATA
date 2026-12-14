# Cloud Provider Analytics

Proyecto integrador · Big Data · ITBA · 2C 2026 · Prof. Diego Mosquera<br>
**Estado: Entrega final — MVP integrado, demostración y defensa**<br>
Autores:
- Francisco Gomes · Legajo 64450
- Iván Josephsohn · Legajo 63737
- Katia Menshikoff · Legajo 64396
- Julián Ariel Szarfmeser · Legajo 67032

Pipeline ETL + Streaming + Serving para analítica de FinOps, Soporte y Producto de un proveedor cloud:
Landing → Bronze → Silver → Gold (Parquet) → Cassandra/AstraDB, con PySpark 4 y Structured Streaming.

![Arquitectura v3](docs/diagramas/arquitectura_v3.png)

## Artefactos de la entrega final

| Artefacto (consigna, Sección 7.5) | Dónde |
|---|---|
| Código reproducible (Bronze/Silver/Gold en Parquet + serving) | [`src/cpa/`](src/cpa) · orquestador `src/cpa/pipeline.py` |
| 5 marts Gold (consigna 7.3) | `org_daily_usage_by_service`, `cost_anomaly_mart`, `revenue_by_org_month`, `tickets_by_org_date`, `genai_tokens_by_org_date` |
| 5 consultas Cassandra (consigna 7.4) con su modelo *query-first* | [`infra/cql/01_schema.cql`](infra/cql/01_schema.cql) · [`infra/cql/02_consultas.cql`](infra/cql/02_consultas.cql) |
| Diccionario de datos (Silver y Gold) | [`docs/07_diccionario_datos.md`](docs/07_diccionario_datos.md) |
| Arquitectura final (sólo lo implementado) | [`docs/diagramas/arquitectura_v3.png`](docs/diagramas/arquitectura_v3.png) · fuente `arquitectura_v3.mmd` |
| Log de decisiones con trade-offs (D-01 a D-19) | [`DECISIONS.md`](DECISIONS.md) |
| Pruebas (28) | [`tests/`](tests) |
| Evidencias de ejecución | [`evidence/final/`](evidence/README.md) |
| Backlog final y su estado | [`docs/06_backlog_final.md`](docs/06_backlog_final.md) |

Los artefactos de las entregas anteriores se conservan sin cambios: Entrega 1 en [`docs/01_documento_diseno.md`](docs/01_documento_diseno.md) y Entrega 2 en [`docs/05_documento_entrega2.md`](docs/05_documento_entrega2.md), con su evidencia en `evidence/e2/`.

## Quickstart (desde un entorno limpio)

Requisitos: Python 3.11+ · Java 17 o 21 · Docker (para Cassandra local) · `unzip` · `git`. La Entrega 2 se probó con Python 3.13.9, OpenJDK 21, PySpark 4.0.1, cassandra-driver 3.30.1 y Cassandra 5.0 sobre macOS (colima), y desde cero en Google Colab (12,2 min).

### 0. Entorno en Windows (WSL 2)

En Windows el pipeline corre dentro de Ubuntu (WSL 2), con Docker Desktop:

1. En PowerShell como administrador: `wsl --install -d Ubuntu-24.04` y crear el usuario de Ubuntu.
2. Instalar Docker Desktop y activar **Settings → Resources → WSL Integration → Ubuntu-24.04**.
3. En la terminal de Ubuntu: `sudo apt update && sudo apt install -y python3-venv openjdk-17-jdk-headless unzip git`.
4. **Clonar el repo dentro de Ubuntu** (no en `/mnt/c/...`): `git clone https://github.com/KatiaMenshikoff/TP-BIGDATA ~/TP-BIGDATA && cd ~/TP-BIGDATA`.

En macOS o Linux se salta este paso: los comandos que siguen son los mismos.

### 1 a 5. Ejecución

```bash
# 1. Dependencias (~2-3 min)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 2. Landing: descomprimir el dataset (inmutable) y verificar hashes.
#    Usar ruta absoluta y comillas. Desde WSL, el disco de Windows está en /mnt/c, por ejemplo:
#    "/mnt/c/Users/<usuario>/Downloads/cloud_provider_challenge_dataset_v1.zip"
scripts/setup_landing.sh "/ruta/absoluta/a/cloud_provider_challenge_dataset_v1.zip"

# 3. Cassandra 5 local (esperar a que el estado sea "healthy", ~1 min)
docker compose -f infra/docker-compose.yml up -d      # o: docker-compose -f infra/docker-compose.yml up -d
docker ps --filter name=cpa-cassandra --format '{{.Status}}'

# 4. Pipeline completo: Bronze batch + streaming, Silver, Gold (5 marts), reconciliación, anomalías y Cassandra
scripts/run_pipeline.sh

# 5. Consultas CQL (Q1 a Q5), pruebas y evidencias
docker exec -i cpa-cassandra cqlsh < infra/cql/02_consultas.cql
pytest -q tests                                # 28 pruebas
PYTHONPATH=src python -m cpa.evidence          # regenera evidence/final/
```

**Etapas sueltas:** `scripts/run_pipeline.sh --stages bronze_batch,silver_masters` (etapas, en orden: `bronze_batch`, `silver_masters`, `gold_batch`, `bronze_stream`, `silver_gold`, `reconcile`, `anomalies`, `serving`, y `backfill` para reconstruir Silver/Gold de todas las fechas). `--no-serving` corre sólo el lake, sin Cassandra.

**Qué arma cada etapa de Gold:**

| Mart Gold | Etapa | Consulta | Tabla Cassandra |
|---|---|---|---|
| `org_daily_usage_by_service` | `silver_gold` (streaming, `foreachBatch`) | Q1 · costos y requests diarios por org y servicio | `usage_by_org_day_service` |
| `org_daily_usage_by_service` | `serving` (ventana de 14 días) | Q2 · top-N servicios por costo en 14 días | `cost_14d_by_org_service` |
| `tickets_by_org_date` | `gold_batch` | Q3 · tickets críticos y SLA breach por día (30 días) | `tickets_by_severity_day` |
| `revenue_by_org_month` | `gold_batch` | Q4 · revenue mensual en USD con créditos e impuestos | `revenue_by_org_month` |
| `genai_tokens_by_org_date` | `silver_gold` (streaming, `foreachBatch`) | Q5 · tokens GenAI y costo estimado por día | `genai_by_org_day` |
| `cost_anomaly_mart` | `anomalies` | — (analítica, D-08) | — |

**Demos:**
- `scripts/demo_idempotencia.sh`: reinicia todo y corre el pipeline 3 veces (normal, re-ejecución, backfill) → `evidence/final/idempotencia/resumen.md`.
- `scripts/demo_late_data.sh`: stream con watermark de 1, 7, 30 y 62 días en lakes temporales → `evidence/final/late_data/resumen.md`.

**AstraDB en lugar de Cassandra local:** copiar `config/.env.example` a `.env` con `ASTRA_DB_SECURE_BUNDLE_PATH`, `ASTRA_DB_TOKEN` (y opcionalmente `ASTRA_DB_KEYSPACE`), crear el keyspace `cpa` desde la consola de Astra y correr `scripts/run_pipeline.sh`. El código detecta las variables y usa AstraDB (D-11).

**Configuración:** `config/pipeline.example.yaml` (copiar a `config/pipeline.yaml` para cambiarla): rutas del lake, Spark, `maxFilesPerTrigger`, watermark, umbrales de calidad y de anomalías. Sin credenciales: los secretos van en `.env` (ignorado por git).

**Google Colab:** subir el repo y el zip a Drive, `!pip -q install -r requirements.txt`, ajustar `paths.lake_root` a Drive y correr `!scripts/run_pipeline.sh --no-serving` (en Colab no hay Docker; para el serving usar AstraDB).

**Limpieza / reinicio:** `scripts/reset.sh` borra Bronze, Silver, Gold, quarantine, checkpoints y metadatos (Landing queda intacta) y vacía las 5 tablas de Cassandra. Bronze y los checkpoints se borran siempre juntos.

**Regenerar los PDF** (requiere pandoc, poppler y Google Chrome): `python scripts/build_pdf.py 05_documento_entrega2` (E2) o `python scripts/build_pdf.py` (E1).

### Solución de problemas

| Síntoma | Causa | Solución |
|---|---|---|
| `$'\r': command not found` al correr un `.sh` | El repo se clonó en Windows y los scripts tienen finales de línea CRLF | Clonar dentro de Ubuntu (paso 0.4). `.gitattributes` fuerza LF en los `.sh` de los clones nuevos |
| `docker: command not found` dentro de Ubuntu | Docker Desktop sin integración con la distribución | Docker Desktop → Settings → Resources → WSL Integration → activar Ubuntu-24.04 |
| `python: command not found` o `No module named 'pyspark'` | Terminal nueva sin el entorno virtual activado | `source .venv/bin/activate` (en cada terminal nueva) |
| `No se encontró <zip>` en `setup_landing.sh` | Ruta relativa o con espacios sin comillas | Ruta absoluta entre comillas (desde WSL: `/mnt/c/Users/...`) |
| `NoHostAvailable` al conectar a Cassandra | El contenedor todavía arranca | Esperar a `healthy` (`docker ps`) o correr con `--no-serving` |
| `docker: 'compose' is not a docker command` | Falta el plugin compose | Usar `docker-compose -f infra/docker-compose.yml up -d` |
| `Cannot connect to the Docker daemon` | Docker Desktop (o colima en macOS) apagado | Abrir Docker Desktop (`colima start` en macOS) |
| Fechas corridas un día | Sesión Spark en hora local | La config fuerza UTC (D-07); no cambiar `session_timezone` |
| El stream no procesa nada | Los checkpoints ya confirmaron esos archivos (es el comportamiento idempotente esperado) | `scripts/reset.sh` para reprocesar desde cero |
| `JAVA_HOME` / `Java gateway process exited` | Java no instalado o versión no soportada | Instalar Java 17 o 21 |

## Estructura

```
README.md            objetivo, arquitectura, ejecución
DECISIONS.md         decisiones, alternativas y trade-offs (D-01 a D-19)
docs/                diseño (E1), implementación (E2), diccionario de datos, diagramas, plan de correcciones, backlog
data/                cómo obtener los datos (no se versionan)
src/cpa/             pipeline: pipeline (etapas), transforms (lógica compartida), schemas, serving, evidence
src/profiling/       perfil de Landing (E1)
src/mapreduce/       flujo batch de referencia MapReduce + PySpark (E1)
notebooks/           exploración con PySpark (Colab)
tests/               28 pruebas: MapReduce, transformaciones, marts, integración del stream
config/              configuración externalizada, sin credenciales
infra/               docker-compose de Cassandra y scripts CQL
scripts/             setup de Landing, ejecución, reinicio, demos, PDF
evidence/            salidas que demuestran la ejecución (E1, e2/ y final/)
```

## Resultados de la Entrega 2 (base del MVP final)

- **43.200 eventos** ingeridos por streaming en 12 micro-batches con watermark de 62 días: 0 descartados. Con 1 día se descartarían 35.383 (81,9 %, medido con Spark); el balance Landing = Bronze + descartes cierra siempre y los tardíos van a `quarantine/late_events`.
- **Silver:** 42.989 eventos válidos + **211 en quarantine** (Q02, costo < −0,01), con `rule_id`, motivo y archivo de origen.
- **Gold `org_daily_usage_by_service`: 11.050 filas, idénticas al MapReduce de la E1** (0 claves de diferencia).
- **Anomalías:** 191 eventos (0,44 %) con z robusto > 3,5 que concentran el 7,5 % del costo.
- **Idempotencia:** 3 corridas con los mismos conteos y 0 claves duplicadas en 19 tablas (lake + Cassandra).

## Novedades de la entrega final

- **Silver `fact_tickets`** con la regla **Q06** (CSAT fuera de [1,5] → nulo + flag; el ticket no se descarta).
- **3 marts Gold nuevos:** `revenue_by_org_month` (FinOps), `tickets_by_org_date` (Soporte) y `genai_tokens_by_org_date` (Producto/GenAI).
- **3 tablas y consultas Cassandra nuevas** (Q3, Q4 y Q5): las 5 consultas de la consigna 7.4 leen una sola partición cada una.
- **4 pruebas nuevas** de los marts y un chequeo del mart GenAI en la prueba de integración del stream.

## Resultados de la entrega final

Corrida completa del 14/12/2026 (commit `85ba96d`, las 8 etapas en OK). Evidencia en `evidence/final/`.

- **Balance:** 43.200 eventos en Landing = 43.200 en Bronze (0 duplicados, 0 tardíos, 0 sin clave).
- **Silver:** 42.989 eventos válidos + 211 en quarantine (Q02). `fact_tickets`: 1.000 tickets, 40 con CSAT fuera de rango (Q06) y 240 abiertos.
- **Gold:**

| Mart | Filas | Control |
|---|---|---|
| `org_daily_usage_by_service` | 11.050 | idéntico al MapReduce de la E1 (0 claves de diferencia) |
| `revenue_by_org_month` | 240 | revenue total 164.184,89 USD = suma de `fact_billing` |
| `tickets_by_org_date` | 984 | 1.000 tickets, 56 críticos |
| `genai_tokens_by_org_date` | 1.131 | 60 fechas |
| `cost_anomaly_mart` | 11.050 | 191 eventos anómalos (0,44 %), 7,5 % del costo, 69 orgs |

- **Cassandra (5 tablas):** `usage_by_org_day_service` 11.050 · `cost_14d_by_org_service` 262 · `tickets_by_severity_day` 364 · `revenue_by_org_month` 240 · `genai_by_org_day` 1.131.
- **Consultas** (`infra/cql/02_consultas.cql`):
  - Q1: 14 filas (servicio × día) de una org entre el 05/08 y el 07/08/2025.
  - Q2: costo de los últimos 14 días por servicio al 31/08/2025; GenAI encabeza con 545,56 USD.
  - Q3: 17 tickets críticos en 15 días de agosto, ninguno con SLA incumplido.
  - Q4: revenue de `org_pbhsahxt` en jun (0,93 USD, ARS), jul (1.209,85 USD, EUR) y ago (2.533,82 USD, USD).
  - Q5: del 14 al 17/07 los tokens quedan nulos (schema v1) y desde el 18/07 aparecen (8.464, 7.846, 3.260 y 2.758).
- **Pruebas:** 28 passed (`evidence/tests_output.txt`).

## Limitaciones
- Sin Delta Lake: la idempotencia se resuelve con overwrite dinámico por partición (D-02).
- La tabla Q3 particiona por severidad (4 particiones): a escala de años habría que agregar un bucket de mes (D-16).
- `genai_tokens` sólo existe desde el 18/07/2025 (schema v2): antes de esa fecha Q5 muestra el costo con tokens nulos (D-17).
- El trabajo pendiente y lo que quedó fuera de alcance está en `docs/06_backlog_final.md`.
