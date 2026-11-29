# SUNAT Risk Scoring

Pipeline de datos y modelado para priorizar contribuyentes con riesgo de ser
**Sujetos sin Capacidad Operativa (SSCO)** a partir de fuentes públicas de SUNAT
y OSCE. Corre sobre AWS (S3, EMR Serverless, Glue, Athena, EC2) y se despliega
con Terraform y GitHub Actions.

> **Estado: avance.** El pipeline de datos (Raw → Gold) y el entrenamiento de la
> matriz de experimentos funcionan de punta a punta. La evaluación, el modelo
> definitivo y la explicabilidad siguen en curso (ver [Estado del proyecto](#estado-del-proyecto)).

## Qué problema resuelve

Dado el Padrón RUC y las órdenes de compra del Estado, estimar qué RUC se parecen
a los que SUNAT ya declaró como SSCO, para ordenar la fiscalización. La etiqueta
sale del registro oficial de SSCO; el resto de fuentes aportan las variables.

## Fuentes de datos

| Fuente | Uso |
|---|---|
| Padrón RUC (mensual, ene-2025 a mar-2026) | Atributos registrales y su historia mes a mes |
| Órdenes de Compra (OSCE/SEACE, mensual, ene-2025 a mar-2026) | Actividad de contratación con el Estado |
| SSCO | Etiqueta objetivo, con fecha de emisión y de firmeza de la resolución |
| Padrón SEE (SUNAT, emisores electrónicos) | Tipos de comprobante y antigüedad como emisor, solo afiliaciones hasta el corte |
| PRICOS | Marca de principales contribuyentes |
| Ingresos tributarios y EPEN | Contexto regional |

Las URLs de descarga están en `src/ingestion/urls.json`.

Versiones del dataset (`src/spark/common/dataset_versions.py`): cada una es un mes de corte de las features. `v1` = jun-2025, `v2` = dic-2025, `v3` = mar-2026. El Job 06 descarta los SSCO cuya resolución se emitió antes del corte (sus features ya reflejan la designación) y manda a test el 30 % de positivos designados más recientemente. Los SSCO con el mismo representante legal van siempre juntos (mismo split y mismo fold). Solo entran RUC que pueden ser SSCO: tipos de contribuyente con algún SSCO, Estado ACTIVO y afiliados al SEE (en v3, ~2,1 M de 13 M RUC, con el 100 % de los SSCO). Los folds de CV de los positivos van en bloques por fecha de emisión, para que un lote de designaciones no quede en train y validación a la vez.

## Arquitectura

```
Fuentes públicas
      │  (EC2 efímera, Terraform)
      ▼
   RAW ──► Job 00 (pandas, runner) ──► SILVER (datasets pequeños)
      │
      ▼  EMR Serverless
 BRONZE (01) ──► SILVER (02) ──┬──► GOLD ruc_features (03)    ──┐
 + cuarentena    + cuarentena  └──► GOLD regional_summary (04) ──┴──► GOLD scoring_dataset (05)
                                                                          │
                                       Glue crawlers + Athena ◄───────────┤
                                                                          ▼
                                    Job 06 model_inputs ──► entrenamiento (SageMaker)
```

| Etapa | Qué hace | Cómputo |
|---|---|---|
| 0a Ingesta Raw | Descarga y sube las fuentes a S3 | EC2 efímera, se destruye al terminar |
| 0b Job 00 | PRICOS, EPEN, Ingresos, SSCO y SEE → Silver | Runner de GitHub (pandas) |
| 1 Bronze (Job 01) | Aplica esquema explícito; lo inválido va a cuarentena | EMR Serverless |
| 2 Silver (Job 02) | Limpieza, validación de RUC (11 dígitos), reporte de calidad | EMR Serverless |
| 3 Gold RUC (Job 03) | Features por RUC | EMR Serverless |
| 4 Gold Regional (Job 04) | Resumen por departamento | EMR Serverless |
| 5 Scoring (Job 05) | Dataset de scoring (features + SSCO) | EMR Serverless |
| 6 Analytics | Crawlers de Glue y queries de Athena | Glue / Athena |
| 7 Verify | Smoke test de integridad del lake | Runner de GitHub |

Los buckets son `raw`, `bronze`, `silver`, `gold` y `artifacts`.

### Decisiones de diseño

- **Idempotencia.** Cada etapa tiene un marcador en S3 y se salta si ni su código
  ni sus entradas cambiaron. Se puede forzar con el input `force` (desde una etapa; `raw` rehace todo).
- **Publicación en dos pasos.** Los steps 02–05 escriben en `_staging/` y se
  publican a la ruta viva solo si el job termina bien (`sync --delete`). Un job
  fallido se reintenta y, si persiste, no toca lo ya publicado.
- **Cuarentena, no descarte.** Filas con esquema inválido (bronze), años fuera de rango o
  RUC inválido (silver) se separan con su motivo; si la tasa por RUC supera
  `MAX_TASA_CUARENTENA_RUC` (0.5) el job aborta antes de escribir Silver.
- **Executors según el volumen.** `maxExecutors = ceil(GB del RAW / 9)`, entre 2 y 16
  (`MAX_EXECUTORS_CAP`), por el tope de 68 vCPU de la aplicación EMR.
- **Contratos.** Los esquemas y reglas están en `contracts/` y `docs/model/`.

Más detalle y limitaciones conocidas en [`src/README.md`](src/README.md).

## Modelado

La matriz de experimentos está en `config/experiments.yml` (semilla 42, métrica de
selección `average_precision`):

Los modelos son de **Spark MLlib**, con features V2 (sin fuga); cada familia va con y
sin pesos de clase:

- **E1 / E2:** regresión logística (LR).
- **E3 / E4:** árbol de decisión (DT).
- **E5 / E6:** random forest (RF).
- **E7 / E8:** gradient-boosted trees (GBT).
- `neg_ratio` en cada experimento: negativos por positivo que se muestrean en train (solo en lo que se ajusta: cada fold de CV se valida completo, con la prevalencia real).
- El campeón se elige por recall@1 % de la CV; en empate decide el PR-AUC de la CV y luego LR.

El entrenamiento corre con Spark en modo local dentro de SageMaker Training Jobs (workflow
`train-models-sagemaker.yml`; resultados con `collect-training-results.yml`).
El código está en `src/models/` (entrenamiento, métricas con bootstrap, curvas,
explicabilidad y consolidación de experimentos).

El modelo oficial es el campeón de cada tanda según esa regla (ver `docs/model/informe_modelado_ssco.md`).

## Estructura del repositorio

```
.github/workflows/   CI, CD y entrenamiento
config/              matriz de experimentos
contracts/           contratos de esquema (Padrón, Órdenes de Compra)
docs/model/          contratos del dataset, features, auditoría de fuga, informe
docs/dashboard.md    guía del dashboard de QuickSight (vistas Athena, datasets, hojas)
infra/               Terraform: storage, services, ingestion, módulos
notebooks/           EDA (calidad, Padrón, target, regional)
scripts/             orquestación (marcadores, limpieza, verificación)
src/spark/           jobs 00–06 y módulos comunes
src/models/          entrenamiento, evaluación, explicabilidad
src/analysis/        queries de Athena y scripts de Glue/Athena
tests/               pruebas
```

## Cómo ejecutarlo

### 1. Infraestructura (una vez)

```bash
cd infra/state    && terraform init && terraform apply   # bucket de estado (estado local, una sola vez)
cd infra/storage  && terraform init && terraform apply   # buckets S3
cd infra/services && terraform init && terraform apply   # EMR, Glue, Athena, IAM
```

`storage` y `services` guardan su estado en el bucket de `infra/state` (una `key`
por stack, bloqueo con `use_lockfile`, requiere Terraform >= 1.10). Si ya tenían
estado local, migrarlo antes de aplicar: `terraform init -migrate-state`.

Los permisos y roles viven en Terraform. Los scripts no tocan IAM.

### 2. Pipeline de datos

El workflow **Data Pipeline** (`pipeline.yml`) corre la DAG completa: ingesta,
jobs 00–05, crawlers, consultas de Athena y verificación. Se dispara solo:

- **CD:** cuando un push a `develop` o `main` toca código de datos
  (`src/spark/`, `src/analysis/queries/`, `src/ingestion/`, `infra/ingestion/`) y CI pasó,
  `ci.yml` lo lanza. Los marcadores en S3 hacen que solo se rehagan las etapas
  cuyo código o datos de entrada cambiaron.
- **A mano:** *Run workflow*; con `force` se rehace desde una etapa (`raw` = todo, re-descargando).

Cada corrida empieza con el job `deploy`, que sube el código una sola vez a
`s3://<artifacts>/jobs/releases/<sha>/` (se borra a los 30 días); todas las
etapas EMR usan esa versión. Hay una sola corrida a la vez (`concurrency`), y
Spark publica a la ruta viva solo si el job termina bien. Cada paso de Spark muestra en el log el `stdout`/`stderr` del driver
(plegado si termina bien, abierto si falla) y un resumen en el *Job Summary*.

Ejecución manual, desde la raíz:

```bash
bash src/spark/jobs/package_jobs.sh
export ARTIFACTS_BUCKET=... RAW_BUCKET=... BRONZE_BUCKET=... SILVER_BUCKET=... GOLD_BUCKET=...
export EMR_APPLICATION_ID=... EMR_EXECUTION_ROLE_ARN=...
bash src/spark/jobs/05_submit_spark_steps.sh --only-steps 01_ingest_bronze
```

#### Carga manual desde el portal

Los archivos subidos por el portal caen en `s3://RAW/_inbox/{fuente}/{periodo}/{carga_id}/{archivo}`.
Antes de la ingesta, `python -m src.ingestion.intake` los valida, les aplica la misma
conversión que la EC2 y los deja en su ruta raw. Solo acepta fuentes con job en
`config/fuentes.json` y archivos con las columnas que espera el lector de raw de la
fuente: padron_ruc y ordenes_compra, la cabecera exacta de `schema_definitions.py` (en orden,
sin distinguir mayúsculas); see y epen, sus constantes de `fuentes/small/`; pricos, `PRICOS_COLUMNAS`;
ssco, la columna RUC y la fecha de emisión; ingresos_tributarios se des-pivotea igual en el portal y en la EC2 (mismo CSV; solo se sube `cdrA13_tabular.csv`) y se rechaza si el Excel no tiene el formato de SUNAT. Lo inválido (fuente desconocida, columnas
faltantes, archivo ilegible) va a `_inbox/_rechazados/` con un `.txt` con el motivo.
**La carga manual gana a la URL:** queda registrada con `url: "manual"` y sin validadores, así que
la EC2 no la pisa. Para volver a la fuente oficial, correr el workflow con el input `force=raw`
(`TF_VAR_force_redownload`).

### 3. Entrenamiento

Ejecutar el workflow **Train & Benchmark SSCO Models (SageMaker)** y luego
**Collect Training Results**. El dataset ronda los 12.6 M de filas y cada
experimento pica cerca de 22 GB de RAM, por eso no entra en un runner de GitHub.

## Desarrollo

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check .
mypy src
pytest -q
```

El CI (`ci.yml`) corre fmt, validate y tflint de Terraform, y ruff, mypy y pytest
de Python. Convención de commits: *conventional commits*.

## Estado del proyecto

| Área | Estado |
|---|---|
| Ingesta Raw y datasets pequeños | Hecho |
| Bronze → Silver → Gold, con cuarentena y reporte de calidad | Hecho |
| CD idempotente con logs por etapa | Hecho (logs de la ingesta EC2 y de Analytics, pendientes) |
| Analytics (Glue + Athena) | Hecho |
| Entrenamiento de la matriz E1–E12 (E7 y E8 sin ejecutar) | Hecho en SageMaker |
| Evaluación y modelo base (E9) | En curso |
| Modelo definitivo y costo de falsos positivos/negativos | Pendiente |
| Explicabilidad | En curso |
| Antigüedad real del RUC | Pendiente: hoy es un proxy por la primera orden de compra |
