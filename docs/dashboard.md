# Dashboard de QuickSight: SSCO

Guía para crear y mantener el dashboard de riesgo SSCO en Amazon QuickSight. El
dashboard lee vistas de Athena sobre el catálogo `sunat_ssco` y muestra los
resultados de los modelos ya entrenados. No entrena ni recalcula nada.

## 1. Resumen

El dashboard tiene tres hojas:

| Hoja | Fuente | Para qué sirve |
|---|---|---|
| **Panorama regional** | `dash_regional` | Vista por departamento: informalidad, recaudación, concentración PRICOS y score del modelo. |
| **Ranking de fiscalización** | `dash_ranking`, `dash_score_distribucion` | Top 1000 RUC por score en el split elegido, filtros de actividad y distribución de scores por clase. |
| **Inferencia por periodo** | `dash_inferencia` | Score y rank de cada RUC por `mes_referencia` (meses posteriores al último corte de entrenamiento), top N y concentración por departamento. |

## 2. Arquitectura

```
Gold (S3 sunat-risk-scoring-gold)
  -> Glue crawlers (catálogo sunat_ssco)
  -> Athena: vistas dash_regional, dash_ranking, dash_score_distribucion, dash_inferencia
  -> QuickSight: 4 datasets SPICE (refresco diario)
  -> Hojas "Panorama regional", "Ranking de fiscalización" e "Inferencia por periodo"
```

Las vistas se crean una sola vez. Los datasets SPICE copian los datos de las
vistas; QuickSight no consulta Athena en cada visita.

## 3. Requisitos previos

### 3.1 Suscripción a QuickSight (manual)

- Edición **Enterprise**, región **us-east-1**.
- La suscripción se hace desde la consola de QuickSight. No está en Terraform.
- Antes de suscribir, revisar en la consola de AWS el costo estimado frente al
  presupuesto `sunat-ssco-monthly`. Referencia: unos 40 USD al mes con 1 autor y
  5 lectores.
- Confirmar que la edición soporta el mapa por departamentos de Perú. Si no lo
  soporta, usar barras o tabla en la hoja regional.

### 3.2 Rol IAM `sunat-ssco-quicksight-role` (Terraform)

El rol es nuevo y lo define Terraform en `infra/services`:

- Trust: `quicksight.amazonaws.com`.
- Política inline: `quicksight-athena-glue-s3-read`.
- Output: `quicksight_role_arn`.

Lo aplica el usuario, con el perfil `bigdata`, **antes** de configurar QuickSight:

```bash
cd infra/services
AWS_PROFILE=bigdata terraform apply
AWS_PROFILE=bigdata terraform output quicksight_role_arn
```

El rol se usa solo si el data source de Athena se crea con `RoleArn`. Si no se
indica, QuickSight usa el rol de servicio por defecto `aws-quicksight-service-role-v0`.
Para que el dashboard use el rol del proyecto, elegirlo al crear el data source.

Permisos del rol:

- Lectura S3 solo en los prefijos `regional_summary`, `ruc_features`,
  `model_outputs/predictions`, `model_runs`, `inferencias` y `model_metrics` del bucket
  `sunat-risk-scoring-gold`. Nunca `scoring_dataset`.
- Lectura y escritura solo en `s3://sunat-risk-scoring-artifacts/athena-results/`.
- Uso del workgroup Athena `sunat-ssco` y lectura del catálogo Glue `sunat_ssco`.
- `gold/inferencias/` lo escribe el job de EMR; el rol solo lo lee.

## 4. Crear las vistas (una sola vez)

Las vistas están en `src/analysis/queries/`:

- `dash_regional.sql`
- `dash_ranking.sql`
- `dash_score_distribucion.sql`
- `dash_inferencia.sql`

Antes de crearlas, validar las columnas y tipos de las tablas base:

```sql
DESCRIBE sunat_ssco.model_metrics;
DESCRIBE sunat_ssco.gold_ruc_features;
```

Después ejecutar los cuatro archivos con el script de Athena. El script no fija
el perfil AWS, así que hay que indicarlo:

```bash
AWS_PROFILE=bigdata ATHENA_WORKGROUP=sunat-ssco GLUE_DATABASE=sunat_ssco \
  ./src/analysis/queries/08_run_athena_query.sh \
  src/analysis/queries/dash_regional.sql \
  src/analysis/queries/dash_ranking.sql \
  src/analysis/queries/dash_score_distribucion.sql \
  src/analysis/queries/dash_inferencia.sql
```

Aviso: el script descarga el resultado como CSV local en `data/results/`. Por
eso solo se usa para `CREATE VIEW` o consultas de verificación como `COUNT(*)` y
`SHOW VIEWS`. No ejecutarlo con `SELECT` sobre `dash_ranking` ni sobre tablas
con RUC, porque el CSV quedaría en la máquina local. En un `CREATE VIEW` ese CSV
no tiene datos y la descarga puede fallar aunque la vista ya exista. Si falla,
comprobar la creación directamente:

```sql
SHOW VIEWS IN sunat_ssco;
SELECT COUNT(*) FROM sunat_ssco.dash_ranking;
```

Las vistas se recrean con `CREATE OR REPLACE VIEW`, así que volver a ejecutar
el script es seguro.

`dash_inferencia` requiere que el crawler gold ya haya catalogado
`gold_inferencias` (partición `mes_referencia`, posiblemente inferida como
entero; la vista usa `CAST`). La etapa `analytics` del pipeline recrea las cuatro vistas en cada corrida
(el rol de GitHub tiene `glue:CreateTable` solo sobre `dash_*`, definido en
Terraform: aplicar `infra/services` una vez). Sin `gold_inferencias`, la etapa omite `dash_inferencia`.

## 5. Data source y datasets SPICE

### 5.1 Data source

- Tipo: Amazon Athena.
- Workgroup: `sunat-ssco`.
- Base: `sunat_ssco`.
- Rol: `sunat-ssco-quicksight-role` (ver 3.2).

### 5.2 Datasets (4, SPICE, refresco diario)

Los datasets SPICE se crean **únicamente** sobre las vistas `dash_regional`,
`dash_ranking`, `dash_score_distribucion` y `dash_inferencia`. Nunca sobre tablas base `gold_*`:
el rol IAM podría leerlas y `gold_ruc_features` contiene columnas que las vistas
excluyen a propósito (por ejemplo `ruc_correlativo`).

| Dataset | Vista | Columnas (lista exacta de la vista) |
|---|---|---|
| `ds_regional` | `dash_regional` | departamento, ruc_activos, pct_informalidad, recaudacion_soles, concentracion_pricos, pct_pricos_sobre_activos, run_id, model_name, variant, dataset_version, experimento, run_tag, es_ultima_corrida, es_campeon, cv_recall_1pct_mean, cv_pr_auc_mean, split, n_ruc_scoreados, n_ssco_reales, score_promedio, n_en_top_1pct, pct_top_1pct_del_depto |
| `ds_ranking` | `dash_ranking` | run_id, model_name, variant, dataset_version, experimento, run_tag, es_ultima_corrida, es_campeon, cv_recall_1pct_mean, cv_pr_auc_mean, split, ruc, score, label, rank_en_split, percentil_rank, departamento, contrata_con_estado, tipo_contribuyente, ciiu_principal, nro_trabajadores, n_ordenes, monto_total_soles, n_entidades_distintas, es_prico, see_afiliado, antiguedad_contratacion_estado_dias, see_antiguedad_dias, see_n_tipos, cambio_estado, cambio_tipo_facturacion, meses_hueco, nuevo_en_periodo, meses_en_padron |
| `ds_score_distribucion` | `dash_score_distribucion` | run_id, model_name, variant, dataset_version, experimento, run_tag, es_ultima_corrida, es_campeon, cv_recall_1pct_mean, cv_pr_auc_mean, split, label, bin_idx, bin_inicio, bin_fin, n_ruc, score_promedio, pct_en_bin, pr_auc, roc_auc |
| `ds_inferencia` | `dash_inferencia` | mes_referencia, run_id, model_name, variant, dataset_version, ruc, score, rank, percentil_rank, lift, es_senal, ya_ssco, departamento, es_ultimo_mes, tipo_contribuyente, ciiu_principal, nro_trabajadores, n_ordenes, monto_total_soles, n_entidades_distintas, es_prico, see_afiliado, antiguedad_contratacion_estado_dias, see_antiguedad_dias, see_n_tipos, cambio_estado, cambio_tipo_facturacion, meses_hueco, nuevo_en_periodo, meses_en_padron |

Reglas de agregación y nulos:

- `dash_regional` es un snapshot que se repite por `run_id` y `split`. Agregar
  con `MAX` o `AVG`, nunca con `SUM`, o las cifras se multiplican.
- En `dash_regional`, `experimento`, `es_ultima_corrida` y `es_campeon` son `NULL`
  para los departamentos sin predicciones.
- `pr_auc` y `roc_auc` solo vienen informadas en `split = 'test'`.
- `ds_inferencia` no tiene `split` ni `label`: son scores de meses sin etiqueta
  conocida, no se evalúan. `rank` y `percentil_rank` son por `mes_referencia` y
  `run_id`.
- `cv_recall_1pct_mean` y `cv_pr_auc_mean` son las métricas de la validación cruzada
  (desde `model_runs`): con ellas se elige y se compara el modelo.

Refresco: programar el refresco diario de los cuatro datasets en SPICE. Un mes
nuevo en `gold/inferencias/` aparece después del siguiente refresco diario, o
antes con un refresco manual del dataset `ds_inferencia`.

## 6. Hojas

### 6.1 Panorama regional

Fuente: `ds_regional`. Mapa o barras por departamento con score promedio,
informalidad y concentración PRICOS. Tabla con el detalle por departamento.

Los departamentos sin predicciones tienen `experimento`, `es_ultima_corrida` y
`dataset_version` en `NULL`. Por eso los filtros de `experimento`,
`dataset_version`, `es_ultima_corrida` y `split` deben aplicarse solo a los
visuales de modelo (`n_ruc_scoreados`, `score_promedio`, `n_en_top_1pct`), no a
los de contexto regional (`ruc_activos`, `pct_informalidad`,
`recaudacion_soles`, `concentracion_pricos`). Así se ven todos los departamentos.

### 6.2 Ranking de fiscalización

Fuentes: `ds_ranking` y `ds_score_distribucion`.

- Tabla de los top 1000 RUC por `rank_en_split`, con `ruc` completo y las
  columnas de contexto.
- Histograma de `pct_en_bin` por `label` a partir de `ds_score_distribucion`.
- Métricas de CV del campeón (`cv_recall_1pct_mean`, `cv_pr_auc_mean`). Las de
  test (`pr_auc`, `roc_auc`) solo se muestran como reporte, rotuladas como test.
- Filtros y orden por señales de actividad (ver 7.4). Cambian la vista de la
  tabla, no el score del modelo.

### 6.3 Inferencia por periodo

Fuente: `ds_inferencia`.

- Control `mes_referencia` de un solo valor, con valor por defecto fijado por el
  filtro `es_ultimo_mes = 1` (al aparecer un mes nuevo, la hoja lo toma sola).
- Tabla top N por `rank` (filtro de N como control numérico), con `ruc` completo
  y las columnas de contexto.
- Barras (o mapa) por `departamento` con el conteo de RUC en el top 1%
  (`percentil_rank <= 0.01`).
- Histograma de `score` del mes elegido.
- Decisión: `es_senal = 1` marca el top 1% del mes (candidato SSCO). El score es una
  probabilidad y la tasa base es ~0.05%: un umbral fijo no marcaría a nadie. Rotular que en
  la CV del campeón ese top 1% captura ~55% de los SSCO reales (`cv_recall_1pct_mean`) con
  PR-AUC ~0.13: es priorización, no certeza. `lift` = score / score medio del mes.
- Opción para ocultar `ya_ssco = 1` y ver solo candidatos que aún no están en la
  lista SSCO.
- Los filtros de `run_id` y `model_name` se dejan en el modelo de la corrida de
  inferencia; no aplican `split` ni `es_ultima_corrida`.

#### Puntero del modelo de inferencia

El orquestador escribe `gold/model_artifacts/actual.json` al terminar una tanda
**completa** (todos los experimentos) y sube la carpeta `spark_model/` del campeón. Con
`--experiments` parcial no lo toca. Formato:

```json
{"run_id": "...", "model_uri": "s3://.../carpeta-del-PipelineModel/", "dataset_version": "v3"}
```

- `model_uri` es la carpeta S3 del `PipelineModel` de MLlib guardado, no un `tar.gz`.
- El `PipelineModel` trae su propio target encoding: el job 07 no lo calcula y no depende
  del job 06.
- Para apuntar a mano a otro modelo: `aws s3 cp actual.json s3://sunat-risk-scoring-gold/model_artifacts/actual.json --profile bigdata`
- Sin el puntero la etapa `inferencia` se omite con un `::notice::` y `dash_inferencia` queda vacío.

## 7. Controles

### 7.1 Modelo por defecto: el campeón de la última tanda (`es_campeon` y `es_ultima_corrida`)

- El dashboard muestra el **campeón** de la última tanda de entrenamiento, elegido
  con la misma regla que el orquestador: mayor recall@1 % de la CV, luego mayor
  PR-AUC de la CV y, en empate, LR.
- Filtros sobre `ds_regional`, `ds_ranking` y `ds_score_distribucion`:
  - `es_campeon = 1` y `es_ultima_corrida = 1`: **fijos** en el análisis
    compartido, sin control visible. Así nunca se mezclan corridas de tandas
    distintas ni modelos que no ganaron.
  - `variant = 'V2'`: **fijo**, sin control visible. Las corridas V1 incluyen
    `Estado`/`Condicion` y son solo un techo de referencia (ver 7.6). `es_campeon`
    ya solo marca corridas V2.
- `run_tag` es el sufijo numérico del `run_id` (la tanda). `es_ultima_corrida`
  vale 1 para todas las corridas del `run_tag` más reciente de cada
  `dataset_version`.
- La comparación entre modelos usa solo métricas de CV (`cv_recall_1pct_mean`,
  `cv_pr_auc_mean`) de la última tanda, sin métricas de test.
- Para revisar una corrida concreta se quitan esos filtros en un análisis aparte
  y se usa el selector `run_id` (ver 7.3).

Por qué existe `es_ultima_corrida`: el `run_id` tiene el formato
`ssco-run-<ID>-<modelo>-<variante>-w1|w0[-<tag>]`, donde `<ID>` es el id del
experimento (E5). Cuando no se pasa `run_tag`, el workflow usa `github.run_id`
como tag (el sufijo del `run_id`), así que cada ejecución crea un `run_id`
nuevo. Repetir el mismo tag sobrescribe `predictions`, `model_runs` y
`model_metrics`, salvo que se use `--reanudar si`, que omite lo ya hecho. Por
eso no conviene fijar un `run_id` en el dashboard.

### 7.2 `dataset_version` (filtro obligatorio)

- `dataset_version` es el corte temporal. E5 tiene corridas en `v2` y en `v3`,
  que son corridas distintas.
- Es un filtro obligatorio de **un solo valor** (sin opción "todos"), porque
  `es_ultima_corrida` y `es_campeon` se calculan por `dataset_version` y mezclar
  cortes confundiría el ranking.
- Valores: `v1` = snapshot 202506, `v2` = 202512, `v3` = 202603.
- No hay un valor por defecto fijado en esta guía: el corte se elige según la
  comparación que se quiera hacer. `dataset_version` debe quedar fijado en un
  único valor.

### 7.3 `run_id` (selector)

- Control de lista desplegable sobre los `run_id` de `model_runs` filtrados por
  `experimento` y `dataset_version`.
- Sirve para revisar corridas concretas en un análisis aparte: quitar los filtros
  `es_campeon` y `es_ultima_corrida` y elegir el `run_id`. El filtro
  `variant = 'V2'` se mantiene fijo (ver 7.1).

### 7.4 Filtros de actividad (hoja de ranking)

Todos los RUC puntuados ya son afiliados SEE y activos, porque así lo filtra el
job 06. Por eso `see_afiliado` es casi siempre 1 y **no sirve para priorizar**.
La actividad se mide con las siguientes columnas:

- `n_ordenes`, `monto_total_soles`, `contrata_con_estado`: actividad con el
  Estado (órdenes de compra).
- `see_antiguedad_dias`, `see_n_tipos`: antigüedad y variedad de comprobantes
  en SEE.
- `cambio_estado`, `cambio_tipo_facturacion`, `meses_hueco`,
  `nuevo_en_periodo`, `meses_en_padron`: movimientos del padrón mensual
  (ene-2025 a mar-2026) ya resumidos. Son flags y contadores acumulados al
  corte, no series mensuales.

Controles propuestos para ordenar y filtrar la tabla de ranking, sin cambiar el
score:

- Orden secundario por `monto_total_soles` o `n_ordenes`.
- Filtro `contrata_con_estado >= 1` y filtro de `monto_total_soles` mínimo.
- Filtro `cambio_estado = 1` o `meses_hueco > 0` para ver RUC con movimientos
  en el padrón.
- Filtro `nuevo_en_periodo = 1`.
- Filtro sobre `see_antiguedad_dias` (menor antigüedad primero).

### 7.5 `split` (filtro, crítico)

- Valor por defecto: `split = 'test'` en todas las hojas y datasets.
- `train` tiene scores inflados porque el modelo se ajustó sobre esos datos.
  Mostrarlo en rankings o métricas da una imagen falsa del riesgo.
- No mezclar `train` en rankings ni métricas. Si se muestra, rotularlo como
  "ajuste (inflado)".

### 7.6 `variant`

- `variant` es el conjunto de features: `V1` o `V2`. `V1` incluye `Estado` y
  `Condicion` solo como referencia de techo; `V2` no tiene fuga y es el oficial.
- No confundir `variant` con `dataset_version`: uno cambia las features, el otro
  cambia la fecha de corte de los datos.

## 8. Notas de interpretación

- `antiguedad_contratacion_estado_dias` es un proxy: mide desde la primera orden
  de compra, no la antigüedad real del RUC. El Padrón no tiene fecha de inscripción.
- El score es una propensión para priorizar fiscalización, no una sentencia sobre
  un contribuyente.

## 9. Compartición y gobernanza

- Compartir el dashboard con el rol **Reader** (solo lectura).
- Deshabilitar la exportación de datos (CSV y Excel) desde QuickSight.
- No compartir el dashboard fuera del equipo.
- **Decisión tomada por el usuario:** la hoja de ranking muestra el `ruc`
  completo. Riesgo aceptado: el `ruc` con prefijo 10 corresponde al DNI de
  personas naturales, y se expone a los lectores del dashboard.
- `doc_representante` no se expone en ninguna vista.

## 10. Actualización después de cada corrida

El dashboard no ve corridas nuevas hasta completar estos pasos:

1. Ejecutar el workflow manual `collect-training-results.yml` con el `run_tag` de
   la corrida.
2. Refrescar los crawlers `sunat-ssco-predictions-crawler`,
   `sunat-ssco-model-runs-crawler` y `sunat-ssco-model-metrics-crawler`. Si
   cambió la capa Gold, refrescar también `sunat-ssco-gold-crawler`
   (`regional_summary` y `ruc_features`).
3. Refrescar los datasets SPICE en QuickSight.

Si una hoja aparece vacía, revisar primero que los crawlers hayan terminado y
que exista una tanda con campeón V2 para el `dataset_version` elegido en
`model_runs`.

## 11. Trabajo futuro

- Features nuevas de movimientos (conteos y fechas de cambios por mes, de
  ene-2025 a mar-2026) requieren cambios en el job 03 y reentrenamiento.
- Quedan fuera del alcance de este dashboard, que no cambia el score del modelo.

## 12. Lista de verificación

- [ ] Suscripción Enterprise en us-east-1 y costo revisado frente a `sunat-ssco-monthly`.
- [ ] `terraform apply` en `infra/services` con `AWS_PROFILE=bigdata` y rol creado.
- [ ] Vistas creadas (`SHOW VIEWS`) y `DESCRIBE` validado.
- [ ] Data source Athena con workgroup `sunat-ssco` y rol `sunat-ssco-quicksight-role`.
- [ ] Cuatro datasets SPICE con refresco diario y solo sobre las vistas `dash_*`.
- [ ] Filtros `es_campeon = 1`, `es_ultima_corrida = 1` y `variant = 'V2'` fijos (sin control para lectores), filtro `dataset_version` fijado en un único valor y filtro `split = 'test'`.
- [ ] Comparación de modelos solo con métricas de CV (`cv_recall_1pct_mean`, `cv_pr_auc_mean`).
- [ ] `terraform apply` aplicado para que el rol de QuickSight lea `gold/inferencias/`, y vista `dash_inferencia` creada a mano.
- [ ] Compartición en modo Reader y exportación deshabilitada.

## 13. Panel "Panel Sunat Block" (vistas v_*)

El panel publicado usa las vistas `v_modelos`, `v_valor_percentiles`, `v_regional_modelo_final` y
`v_ranking_fiscalizacion`, más `dash_score_distribucion` y `dash_inferencia`. Las `v_*` no fijan un
`run_id` ni un experimento: leen `dash_corridas` y siguen al campeón (`es_campeon = 1`) de la última
tanda (`es_ultima_corrida = 1`) de la `dataset_version` más reciente. `v_modelos` lista todas las
corridas de esa tanda; las hojas "Calidad del experimento elegido" filtran `es_campeon = 1`. La
etapa `analytics` recrea todas estas vistas en cada corrida; tras ella, refrescar los datasets
SPICE. La hoja "Inferencia por periodo" lee `dash_inferencia` del último mes (`es_ultimo_mes = 1`).
`v_valor_percentiles` suma órdenes de silver (`ordenes_compra/`): el rol de QuickSight lo lee por Terraform.
