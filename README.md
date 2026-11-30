# SUNAT Risk Scoring

Pipeline de datos y modelo para priorizar contribuyentes con riesgo de ser
**Sujetos sin Capacidad Operativa (SSCO)** a partir de fuentes públicas de SUNAT
y OSCE. Corre sobre AWS (S3, EMR Serverless, Glue, Athena, SageMaker, QuickSight) y se
despliega con Terraform y GitHub Actions.

**Resultado:** en el conjunto de prueba (622.521 contribuyentes, 316 SSCO), revisar el
1 % de mayor puntaje del modelo encuentra el **31,3 %** de los SSCO (99 de 316), un SSCO por cada
63 contribuyentes revisados, frente a 1.970 sin priorizar. Detalle en [Resultados](#resultados).

## Contenido

1. [Qué problema resuelve](#qué-problema-resuelve)
2. [Fuentes de datos](#fuentes-de-datos)
3. [Arquitectura](#arquitectura)
4. [Reproducir el proyecto desde cero](#reproducir-el-proyecto-desde-cero)
5. [Ejecución de extremo a extremo](#ejecución-de-extremo-a-extremo)
6. [Modelado](#modelado)
7. [Resultados](#resultados)
8. [Estructura del repositorio](#estructura-del-repositorio)
9. [Desarrollo y pruebas](#desarrollo-y-pruebas)
10. [Estado del proyecto](#estado-del-proyecto)

## Qué problema resuelve

Hoy los SSCO ("empresas fantasma") se identifican de forma reactiva, cuando sus comprobantes ya
circularon, y no existe un ranking de riesgo que priorice la revisión. Dado el Padrón RUC y las
fuentes públicas relacionadas, el modelo estima qué RUC se parecen a los que SUNAT ya declaró como
SSCO, para ordenar la fiscalización. La etiqueta sale de la lista oficial de SSCO; el resto de
fuentes aportan las variables. El score es una priorización de riesgo, no una determinación: el
procedimiento SSCO incluye verificación de campo e impugnación.

## Fuentes de datos

| Fuente | Uso |
|---|---|
| Padrón RUC (mensual, ene-2025 a mar-2026, 15 fotos) | Atributos registrales y su historia mes a mes |
| Órdenes de Compra (OSCE/SEACE, mensual, ene-2025 a mar-2026) | Actividad de contratación con el Estado |
| SSCO | Etiqueta objetivo, con fecha de emisión y de firmeza de la resolución |
| Padrón SEE (SUNAT, emisores electrónicos) | Tipos de comprobante y antigüedad como emisor, solo afiliaciones hasta el corte |
| PRICOS | Marca de principales contribuyentes (se excluyen del modelo) |
| Ingresos tributarios y EPEN | Contexto regional |

Las URLs de descarga están en `src/ingestion/urls.json`. No hace falta bajar nada a mano: la ingesta
los descarga a S3.

Versiones del dataset (`src/spark/common/dataset_versions.py`): cada una es un mes de corte de las
features. `v1` = jun-2025, `v2` = dic-2025, `v3` = mar-2026 (**la que usa el modelo final**). El Job 06
descarta los SSCO cuya resolución se emitió antes del corte (sus features ya reflejan la designación)
y manda a test el 30 % de positivos designados más recientemente. Los SSCO con el mismo representante
legal van siempre juntos (mismo split y mismo fold). Solo entran RUC que pueden ser SSCO: tipos de
contribuyente con algún SSCO, Estado ACTIVO y afiliados al SEE. En v3 son 2.075.020 RUC y 47 columnas.
Los folds de CV de los positivos van en bloques por fecha de emisión, para que un lote de
designaciones no quede en train y validación a la vez.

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
                                                                          │
                          Jobs 07-08 inferencia (modelo campeón) ◄────────┘
                                                                          ▼
                                                  Athena (vistas dash_*) ──► QuickSight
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
| 5b Inferencia (Jobs 07 y 08) | Dataset de inferencia y puntuación con el campeón (`model_artifacts/actual.json`) | EMR Serverless |
| 6 Analytics | Crawlers de Glue y queries de Athena | Glue / Athena |
| 7 Verify | Smoke test de integridad del lake | Runner de GitHub |
| Modelo (Job 06 + entrenamiento) | `model_inputs` y 8 experimentos con Spark MLlib | EMR Serverless + SageMaker |

Los buckets son `raw`, `bronze`, `silver`, `gold` y `artifacts`.

### Decisiones de diseño

- **Idempotencia.** Cada etapa tiene un marcador en S3 y se salta si ni su código
  ni sus entradas cambiaron. Se puede forzar con el input `force` (desde una etapa; `raw` rehace todo).
- **Publicación en dos pasos.** Los steps 02–05 escriben en `_staging/` y se
  publican a la ruta viva solo si el job termina bien (`sync --delete`). Un job
  fallido se reintenta (2 intentos) y, si persiste, no toca lo ya publicado.
- **Cuarentena, no descarte.** Filas con esquema inválido (bronze), años fuera de rango o
  RUC inválido (silver) se separan con su motivo; si la tasa por RUC supera
  `MAX_TASA_CUARENTENA_RUC` (0.5) el job aborta antes de escribir Silver. La tasa se reporta por
  fuente, año y mes en `silver_quality_report`.
- **Escala según el volumen.** `maxExecutors = ceil(GB del RAW / 9)`, entre 2 y 16
  (`MAX_EXECUTORS_CAP`), por el tope de 68 vCPU de la aplicación EMR; las particiones de shuffle son
  `max(64, GB del RAW × 4)`. Sin cambios de código al crecer los datos.
- **Contratos.** Los esquemas y reglas están en `contracts/` y `docs/model/`; el código que los
  valida está en `src/spark/common/schema_contracts.py`.
- **Costo.** EMR Serverless se detiene sola a los 15 minutos sin uso; las zonas son Parquet
  particionado; el entrenamiento usa una sola instancia; hay un presupuesto mensual con alertas.

Más detalle y limitaciones conocidas en [`src/README.md`](src/README.md).

## Reproducir el proyecto desde cero

Todo corre en AWS y se orquesta con GitHub Actions. Hace falta una cuenta de AWS propia y un fork
del repositorio.

### 0. Requisitos

| Herramienta | Versión | Para qué |
|---|---|---|
| Cuenta de AWS con permisos de administrador (solo para el paso 1) | — | Crear la infraestructura |
| AWS CLI | v2 | Terraform y consultas |
| Terraform | >= 1.10 | Infraestructura (el bloqueo de estado usa `use_lockfile`) |
| GitHub CLI (`gh`) | reciente | Lanzar los workflows desde la terminal |
| Python | 3.11 | Pruebas y desarrollo local |
| Git | cualquiera | — |

Región usada: `us-east-1`. Costo aproximado de una reproducción completa: ver
[Costos](#costos-aproximados).

### 1. Infraestructura (una vez)

```bash
git clone https://github.com/<tu-usuario>/sunat-risk-scoring.git && cd sunat-risk-scoring
aws configure            # o aws login / aws sso login, con un usuario administrador

# Copiar y editar los tfvars de cada stack (nombres de bucket únicos, repo de GitHub, correo de alertas)
for d in state storage services ingestion; do cp infra/$d/terraform.tfvars.example infra/$d/terraform.tfvars; done
```

Valores que **hay que cambiar** en los `terraform.tfvars`:

- Nombres de bucket: los de S3 son únicos en todo AWS, así que cambia el prefijo `sunat-risk-scoring-*`
  en `state`, `storage`, `services` e `ingestion` (deben coincidir entre stacks).
- `infra/services/terraform.tfvars`: `github_repo = "<usuario>/<repositorio>"` (formato
  `owner/repo`; el rol OIDC solo acepta ese repositorio) y `budget_alert_emails`.
- `infra/ingestion/terraform.tfvars`: `aws_profile = ""` si no usas un perfil con nombre.

```bash
cd infra/state    && terraform init && terraform apply && cd ../..   # bucket de estado (estado local, una sola vez)
cd infra/storage  && terraform init && terraform apply && cd ../..   # buckets S3
cd infra/services && terraform init && terraform apply && cd ../..   # EMR, Glue, Athena, IAM, SageMaker, QuickSight
```

`storage` y `services` guardan su estado en el bucket de `infra/state` (una `key`
por stack). Los permisos y roles viven en Terraform; los scripts no tocan IAM.
`infra/ingestion` no se aplica a mano: la ingesta lo crea y lo destruye en cada corrida.

### 2. Conectar GitHub con AWS

Al terminar `infra/services`, guarda los valores de salida:

```bash
cd infra/services && terraform output && cd ../..
```

En el repositorio de GitHub, crea el **environment** `aws` (Settings → Environments) y registra:

| Tipo | Nombre | Valor (salida de Terraform) |
|---|---|---|
| Secret | `AWS_ROLE_ARN` | `github_actions_role_arn` |
| Variable | `EMR_APPLICATION_ID` | `emr_application_id` |
| Variable | `EMR_EXECUTION_ROLE_ARN` | `emr_execution_role_arn` |
| Variable | `GLUE_ROLE_ARN` | `glue_crawler_role_arn` |
| Variable | `SAGEMAKER_ROLE_ARN` | `sagemaker_execution_role_arn` |

Con `gh`:

```bash
gh secret set AWS_ROLE_ARN --env aws --body "<github_actions_role_arn>"
gh variable set EMR_APPLICATION_ID --body "<emr_application_id>"
gh variable set EMR_EXECUTION_ROLE_ARN --body "<emr_execution_role_arn>"
gh variable set GLUE_ROLE_ARN --body "<glue_crawler_role_arn>"
gh variable set SAGEMAKER_ROLE_ARN --body "<sagemaker_execution_role_arn>"
```

Si cambiaste los nombres de bucket, define también las variables `RAW_BUCKET`, `BRONZE_BUCKET`,
`SILVER_BUCKET`, `GOLD_BUCKET`, `ARTIFACTS_BUCKET` y `DATALAKE_BUCKET` con esos nombres
(`AWS_REGION` y `ATHENA_WORKGROUP` tienen valores por defecto). Los secretos
`SUPABASE_FUNCTIONS_URL` y `PIPELINE_WEBHOOK_SECRET` son opcionales: solo alimentan el portal de
avance; sin ellos esos pasos no hacen nada.

### 3. Verificar el entorno (opcional, sin AWS)

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
ruff check . && ruff format --check . && mypy src && pytest -q
```

## Ejecución de extremo a extremo

El pipeline completo son tres comandos, uno por fase. Cada workflow es idempotente y se puede
repetir sin rehacer lo que ya terminó.

```bash
# 1) Datos: ingesta -> Bronze -> Silver -> Gold -> inferencia -> Athena -> verificación 
gh workflow run pipeline.yml -f force=raw
gh run watch                       # elegir la corrida en curso y esperar a que termine

# 2) Modelo: model_inputs (Job 06) + 8 experimentos en SageMaker 
gh workflow run train-models-sagemaker.yml -f experiments=ALL -f dataset_version=v3 -f run_tag=mi-corrida
gh run watch

# 3) Resultados: estado del Training Job y leaderboard de la corrida
gh workflow run collect-training-results.yml -f run_tag=mi-corrida
```

Notas:

- `-f force=raw` descarga todo de nuevo. En ejecuciones posteriores usa `force=ninguna` (o no
  pases `force`): solo se rehacen las etapas cuyo código o datos cambiaron.
- `run_tag` identifica la corrida: repetir el mismo tag reanuda sin repetir experimentos terminados.
  Para correr solo algunos experimentos: `-f experiments=E5,E6`.
- Al terminar una tanda, el orquestador publica el campeón en `gold/model_artifacts/actual.json`.
  Para puntuar con él, vuelve a correr el pipeline de datos: la etapa de inferencia (Jobs 07 y 08)
  lo toma de ahí. Si todavía no hay modelo, esa etapa se omite.
- También desde la interfaz: pestaña **Actions** → workflow → *Run workflow*.
- Un push a `develop` o `main` que toque código de datos lanza el pipeline solo, después de que
  pase el CI.

### Ver los resultados

Los crawlers de Glue catalogan las tablas; las consultas se hacen con Athena (workgroup `sunat-ssco`,
base `sunat_ssco`):

```bash
aws athena start-query-execution --work-group sunat-ssco \
  --query-execution-context Database=sunat_ssco \
  --query-string "SELECT * FROM dash_corridas ORDER BY fecha DESC LIMIT 20"
```

Tablas y vistas principales: `silver_*`, `gold_ruc_features`, `model_inputs`, `model_metrics`,
`predictions`, `dash_corridas`, `dash_ranking`, `dash_regional`, `dash_inferencia`,
`silver_quality_report`. El dashboard de QuickSight y sus vistas están en
[`docs/dashboard.md`](docs/dashboard.md); la ingesta a SPICE de QuickSight es manual.

### Ejecución manual por partes

Spark, desde la raíz (útil para depurar una etapa):

```bash
bash src/spark/jobs/package_jobs.sh
export ARTIFACTS_BUCKET=... RAW_BUCKET=... BRONZE_BUCKET=... SILVER_BUCKET=... GOLD_BUCKET=...
export EMR_APPLICATION_ID=... EMR_EXECUTION_ROLE_ARN=...
bash src/spark/jobs/05_submit_spark_steps.sh --only-steps 01_ingest_bronze
```

Entrenamiento sin GitHub Actions (SageMaker, con credenciales de AWS en el entorno):

```bash
python -m src.models.orchestrator --target sagemaker --experiments ALL \
  --dataset_version v3 --run_tag mi-corrida
```

### Carga manual desde el portal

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

### Costos aproximados

| Concepto | Costo medido |
|---|---:|
| Pipeline de datos completo (EMR Serverless, 34,5 min) | US$ 1,08 por corrida |
| Entrenamiento de los 8 experimentos (SageMaker `ml.m5.4xlarge`) | unos US$ 7,5 (estimado: US$ 4,2 + US$ 3,3 en dos tandas) |
| Prueba de escalabilidad 5× | US$ 4,87 |

El presupuesto mensual y sus alertas se definen en `infra/services/terraform.tfvars`
(`monthly_budget_usd`). Para apagar la infraestructura de servicios sin tocar los datos:
`cd infra/services && terraform destroy` (los buckets viven en `infra/storage`).

## Modelado

La matriz de experimentos está en `config/experiments.yml` (semilla 42). Los modelos son de
**Spark MLlib**, con features V2 (sin fuga); cada familia va con y sin pesos de clase.

> **No confundir `v3` con `V2`.** `v3` es la **versión del dataset** (corte de marzo de 2026), y es la
> que usa el modelo final. `V2` es la **variante de variables** (sin `Estado` ni `Condicion`, que
> filtrarían la etiqueta); por eso el `run_id` del campeón es `ssco-run-E6-rf-v2-w0-...`. El modelo
> final se entrenó con el dataset v3 y las variables V2.

- **E1 / E2:** regresión logística (LR).
- **E3 / E4:** árbol de decisión (DT).
- **E5 / E6:** random forest (RF).
- **E7 / E8:** gradient-boosted trees (GBT).
- `neg_ratio` 200: negativos por positivo que se muestrean en train (solo en lo que se ajusta; cada
  fold de CV se valida completo, con la prevalencia real).
- El preprocesamiento y el target encoding (m-estimate) van dentro del `PipelineModel` guardado.
- El campeón se elige por recall@1 % de la CV por bloques; en empate decide el PR-AUC de la CV y luego LR.

El entrenamiento corre con Spark en modo local dentro de SageMaker Training Jobs
(`train-models-sagemaker.yml`; resultados con `collect-training-results.yml`). El código está en
`src/models/` (entrenamiento, métricas con bootstrap, curvas, explicabilidad y consolidación).
Informe técnico: [`docs/model/informe_modelado_ssco.md`](docs/model/informe_modelado_ssco.md).

## Resultados

Medidos sobre `model_inputs` v3 (corte mar-2026). Train: 1.452.499 RUC, 687 SSCO. Test: 622.521 RUC,
316 SSCO. Los leaderboards y las métricas por corrida están en S3 (`gold/model_leaderboards/` y
`gold/model_metrics/`) y en las vistas `dash_corridas` y `model_metrics` de Athena.

### Pipeline de datos

| Medida | Valor |
|---|---:|
| Padrón procesado | 15 fotos, 191.408.828 filas |
| RUC en la última foto (mar-2026) | 13,2 millones |
| Órdenes de compra en Silver | 3.124.332 |
| Tiempo del pipeline completo (EMR) | 34,5 min |
| Costo por corrida | US$ 1,08 |
| RUC inválidos en Silver (Padrón, Órdenes, SEE, SSCO) | 0 |
| Cuarentena por RUC inválido, Órdenes de compra | 0,064 % (máximo mensual 0,22 %) |

### Los 8 experimentos

| Exp. | Modelo | Pesos | Recall@1 % CV | Recall@1 % test (IC 95 %) | PR-AUC test | ROC-AUC test |
| :-: | :-: | :-: | ---: | :--- | ---: | ---: |
| E1 | LR | sí | 0,506 | 0,342 (0,284 – 0,396) | 0,034 | 0,892 |
| E2 | LR | no | 0,537 | 0,348 (0,297 – 0,401) | 0,043 | 0,897 |
| E3 | DT | sí | 0,471 | 0,316 (0,270 – 0,365) | 0,012 | 0,821 |
| E4 | DT | no | 0,290 | 0,158 (0,116 – 0,197) | 0,015 | 0,575 |
| E5 | RF | sí | 0,543 | 0,329 (0,278 – 0,380) | 0,035 | 0,883 |
| **E6** 🏆 | **RF** | **no** | **0,553** | **0,313 (0,261 – 0,358)** | **0,051** | **0,860** |
| E7 | GBT | sí | 0,521 | 0,304 (0,257 – 0,352) | 0,040 | 0,902 |
| E8 | GBT | no | 0,543 | 0,320 (0,268 – 0,372) | 0,045 | 0,878 |

**Campeón: E6, random forest sin pesos** (`numTrees` 300, `maxDepth` 20, `minInstancesPerNode` 20,
`featureSubsetStrategy` 0.5). En test detecta el **31,3 %** de los SSCO con el 1 % de mayor puntaje
(99 de 316), el 49,7 % con el 5 %, con un lift de 31,3 veces el azar y PR-AUC 0,051 (unas 100 veces la
línea de azar, 0,0005).


### Línea base del negocio

Métrica: contribuyentes que hay que revisar para encontrar un SSCO. Al revisar el 1 % del test (6.226):

| | Sin priorizar | Regla simple B1 | Modelo E6 |
| :--- | ---: | ---: | ---: |
| % de los 316 SSCO encontrados | 1,0 % | 0,6 % | **31,3 %** |
| Contribuyentes revisados por SSCO encontrado | 1.970 | ~3.400 | **63** |

Esos 99 SSCO habrían sido alertados una mediana de 170 días antes de su resolución (medido desde el
corte del 31-mar-2026). "Sin priorizar" es la proporción de SSCO de toda la población de test
(316 de 622.521); la regla B1 es `baseline_analyst_rule` en `src/models/evaluation/baselines.py`
(no habido o no hallado, cero trabajadores, contrata con el Estado con 1 o ningún trabajador).

### Escalabilidad

Prueba con 1×, 5× y 10× el volumen del Padrón (53 GB de RAW como base). Detalle en
[`docs/escalabilidad.md`](docs/escalabilidad.md).

| Factor | Resultado | Tiempo EMR | Costo | Executors |
| ---: | :--- | ---: | ---: | ---: |
| 1× | completa | 34,5 min | US$ 1,08 | 6 |
| 5× | completa | 63,7 min | US$ 4,87 | 16 |
| 10× | falla en el paso 03 (disco local lleno) | — | — | 16 |

De 1× a 5× el tiempo crece menos que el volumen (exponente 0,38). Con el techo de 16 executors, el
10× necesita más disco local del que suman. Una sola máquina falla ya en el paso 02 (23,2 GB de disco
necesarios frente a 20 GB).

## Estructura del repositorio

```
.github/workflows/   CI, CD, pipeline, entrenamiento y recolección de resultados
config/              matriz de experimentos y fuentes
contracts/           contratos de esquema (Padrón, Órdenes de Compra)
docs/model/          contratos, features, auditoría de fuga, informe y resultados
docs/dashboard.md    guía del dashboard de QuickSight (vistas Athena, datasets, hojas)
docs/escalabilidad.md  prueba de escalabilidad
infra/               Terraform: state, storage, services, ingestion, módulos
notebooks/           EDA (calidad, Padrón, target, regional)
perf/                herramientas de la prueba de escalabilidad
scripts/             orquestación (marcadores, limpieza, verificación)
src/ingestion/       descarga de fuentes y carga manual
src/spark/           jobs 00–08 y módulos comunes
src/models/          entrenamiento, evaluación, explicabilidad
src/analysis/        queries de Athena y scripts de Glue/Athena
tests/               pruebas
web/, supabase/      portal de carga y avance
```

## Desarrollo y pruebas

```bash
pip install -r requirements-dev.txt
ruff check . && ruff format --check .
mypy src
pytest -q
```

El CI (`ci.yml`) corre fmt, validate y tflint de Terraform, y ruff, mypy y pytest de Python.
Convención de commits: *conventional commits*. Las pruebas necesitan Java 17 (`jdk4py` lo trae con
`requirements-dev.txt`) y `pyspark==3.5.8`.
