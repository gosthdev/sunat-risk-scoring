#!/usr/bin/env bash
# ==============================================================================
# 05_submit_spark_steps.sh
#
# Orquestador de ejecución secuencial para los 5 steps de Spark sobre
# AWS EMR Serverless:
#   1. 01_ingest_bronze.py
#   2. 02_clean_silver.py
#   3. 04_regional_gold.py   (antes que 03: 03 une su regional_summary)
#   4. 03_feature_gold.py
#   5. 05_scoring_dataset_gold.py
#
# Variables de entorno requeridas:
#   - EMR_APPLICATION_ID     : ID de la aplicación EMR Serverless
#   - EMR_EXECUTION_ROLE_ARN : ARN del rol de ejecución de EMR
#   - ARTIFACTS_BUCKET       : Nombre del bucket de soporte (jobs, logs)
#   - DATALAKE_BUCKET        : Nombre del bucket de datos (raw, bronze, silver, gold)
#
# Variables opcionales:
#   - AWS_REGION             : Región AWS (por defecto: us-east-1)
#   - STEP_TIMEOUT_MINUTES   : Tope por intento en EMR (executionTimeoutMinutes); sin
#                              definir usa el de EMR (720). pipeline.yml lo fija en 100.
#   - JOBS_PREFIX            : Prefijo del código en ARTIFACTS_BUCKET (por defecto: jobs;
#                              pipeline.yml usa jobs/releases/<sha> para no mezclar versiones)
#   - POLL_INTERVAL_SECONDS  : Intervalo de sondeo en segundos (por defecto: 15)
#   - STEP_MAX_ATTEMPTS      : Intentos por step antes de abortar (por defecto: 2)
#   - RETRY_BACKOFF_SECONDS  : Espera entre intentos (por defecto: 30)
#   - PENDING_PERIODS        : Alcance de 01/02 por fuente (ver incremental.py): "fuente=FULL
#                              fuente2=2026-04,2026-05". Sin definir = todas en FULL; vacío = se omite.
#   - FUENTES_JSON           : Registro de fuentes (por defecto config/fuentes.json)
#   - RAW_GB                 : GB del RAW a procesar; si no se da, se mide en la capa
#                              raw (si falla, se usa el techo)
#   - SHUFFLE_PARTITIONS     : Particiones de shuffle; si no se da, max(64, RAW_GB * 4)
#   - MIN_EXECUTORS          : Piso de executors (por defecto: 2)
#   - MAX_EXECUTORS_CAP      : Techo duro de executors (por defecto: 16). Con 4 vCPU
#                              por executor y 4 del driver son 68 vCPU, el tope de la
#                              aplicación EMR (infra/services emr_max_cpu).
# ==============================================================================

set -euo pipefail

AWS_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-15}"
STEP_MAX_ATTEMPTS="${STEP_MAX_ATTEMPTS:-2}"
RETRY_BACKOFF_SECONDS="${RETRY_BACKOFF_SECONDS:-30}"
MIN_EXECUTORS="${MIN_EXECUTORS:-2}"
MAX_EXECUTORS_CAP="${MAX_EXECUTORS_CAP:-16}"
if (( MIN_EXECUTORS > MAX_EXECUTORS_CAP )); then
  echo "WARN: MIN_EXECUTORS (${MIN_EXECUTORS}) supera MAX_EXECUTORS_CAP (${MAX_EXECUTORS_CAP}); se usa el techo." >&2
  MIN_EXECUTORS="$MAX_EXECUTORS_CAP"
fi
EMR_APPLICATION_NAME="${EMR_APPLICATION_NAME:-sunat-ssco-spark}"
DATALAKE_BUCKET="${DATALAKE_BUCKET:-sunat-risk-scoring-raw}"
ARTIFACTS_BUCKET="${ARTIFACTS_BUCKET:-sunat-risk-scoring-artifacts}"
JOBS_PREFIX="${JOBS_PREFIX:-jobs}"
RAW_BUCKET="${RAW_BUCKET:-sunat-risk-scoring-raw}"
BRONZE_BUCKET="${BRONZE_BUCKET:-sunat-risk-scoring-bronze}"
SILVER_BUCKET="${SILVER_BUCKET:-sunat-risk-scoring-silver}"
GOLD_BUCKET="${GOLD_BUCKET:-sunat-risk-scoring-gold}"
# Si no se da, se calcula con el volumen del RAW (ver dimensionamiento).
SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-}"

# ------------------------------------------------------------------------------
# 1. Resolución y Validación de variables
# ------------------------------------------------------------------------------
MISSING_VARS=0

# Auto-descubrimiento de EMR_APPLICATION_ID por nombre si no fue especificada
if [[ -z "${EMR_APPLICATION_ID:-}" ]]; then
  echo "INFO: 'EMR_APPLICATION_ID' no fue provista. Buscando aplicación '$EMR_APPLICATION_NAME' en región '$AWS_REGION'..."
  EMR_APPLICATION_ID=$(aws emr-serverless list-applications \
    --region "$AWS_REGION" \
    --query "applications[?name=='$EMR_APPLICATION_NAME' && state!='TERMINATED'].id | [0]" \
    --output text 2>/dev/null || true)

  if [[ -z "$EMR_APPLICATION_ID" || "$EMR_APPLICATION_ID" == "None" ]]; then
    echo "ERROR: No se encontró una aplicación EMR Serverless activa con el nombre '$EMR_APPLICATION_NAME'." >&2
    MISSING_VARS=1
  else
    echo "✓ Aplicación EMR detectada automáticamente: $EMR_APPLICATION_ID"
  fi
fi

# Auto-inferencia de EMR_EXECUTION_ROLE_ARN si no fue especificada
if [[ -z "${EMR_EXECUTION_ROLE_ARN:-}" ]]; then
  echo "INFO: 'EMR_EXECUTION_ROLE_ARN' no provista. Infiriendo rol desde caller-identity..."
  ACCOUNT_ID=$(aws sts get-caller-identity --query "Account" --output text 2>/dev/null || true)
  if [[ -n "$ACCOUNT_ID" && "$ACCOUNT_ID" != "None" ]]; then
    EMR_EXECUTION_ROLE_ARN="arn:aws:iam::${ACCOUNT_ID}:role/sunat-ssco-emr-serverless-role"
    echo "✓ Rol EMR inferido: $EMR_EXECUTION_ROLE_ARN"
  else
    echo "ERROR: La variable de entorno 'EMR_EXECUTION_ROLE_ARN' no está definida y no se pudo inferir." >&2
    MISSING_VARS=1
  fi
fi

if [[ -z "${ARTIFACTS_BUCKET:-}" ]]; then
  echo "ERROR: La variable de entorno 'ARTIFACTS_BUCKET' no está definida." >&2
  MISSING_VARS=1
fi

if [[ -z "${DATALAKE_BUCKET:-}" ]]; then
  echo "ERROR: La variable de entorno 'DATALAKE_BUCKET' no está definida." >&2
  MISSING_VARS=1
fi

if [[ "$MISSING_VARS" -ne 0 ]]; then
  echo "Por favor define todas las variables de entorno requeridas antes de ejecutar este script." >&2
  exit 1
fi

# ------------------------------------------------------------------------------
# 2. Definición y Selección de Steps
# ------------------------------------------------------------------------------
ONLY_STEPS="${ONLY_STEPS:-}"
while [[ $# -gt 0 ]]; do
  case "$1" in
    --only-steps|--only-step|--steps|--step)
      ONLY_STEPS="$2"
      shift 2
      ;;
    *)
      if [[ "$1" =~ ^0[1-6] ]]; then
        ONLY_STEPS="$1"
        shift
      else
        echo "WARN: Parámetro desconocido: $1" >&2
        shift
      fi
      ;;
  esac
done

ALL_STEPS=(
  "01_ingest_bronze"
  "02_clean_silver"
  "04_regional_gold"
  "03_feature_gold"
  "05_scoring_dataset_gold"
)

# Steps que solo se ejecutan si se piden con --only-steps (no forman parte del pipeline base).
OPTIONAL_STEPS=(
  "06_dataset_curado"
  "07_dataset_inferencia"
  "08_inferencia"
)
KNOWN_STEPS=("${ALL_STEPS[@]}" "${OPTIONAL_STEPS[@]}")

if [[ -n "${ONLY_STEPS}" ]]; then
  STEPS=()
  NORMALIZED_STEPS=$(echo "${ONLY_STEPS}" | tr ',' ' ')
  for raw_s in ${NORMALIZED_STEPS}; do
    clean_s="${raw_s%.py}"
    clean_s="$(echo "$clean_s" | xargs)"
    if [[ -z "$clean_s" ]]; then
      continue
    fi
    for full_step in "${KNOWN_STEPS[@]}"; do
      if [[ "$clean_s" == "$full_step" || "$full_step" == "${clean_s}"* || "$clean_s" == "job${full_step:0:2}"* ]]; then
        clean_s="$full_step"
        break
      fi
    done
    STEPS+=("$clean_s")
  done
else
  STEPS=("${ALL_STEPS[@]}")
fi

TOTAL_STEPS="${#STEPS[@]}"
PY_FILES_URI="s3://${ARTIFACTS_BUCKET}/${JOBS_PREFIX}/common.zip"
LOG_URI="s3://${ARTIFACTS_BUCKET}/emr-logs/"

echo "========================================================================"
echo "Iniciando Pipeline EMR Serverless (${TOTAL_STEPS} step(s))"
echo "Aplicación EMR ID : ${EMR_APPLICATION_ID}"
echo "Región AWS        : ${AWS_REGION}"
echo "Bucket Artefactos : ${ARTIFACTS_BUCKET}"
echo "Código (jobs)     : s3://${ARTIFACTS_BUCKET}/${JOBS_PREFIX}/"
echo "Bucket DataLake   : ${DATALAKE_BUCKET}"
echo "Steps a ejecutar  : ${STEPS[*]}"
echo "Total de Steps    : ${TOTAL_STEPS}"
echo "========================================================================"

# ------------------------------------------------------------------------------
# 3. Rutas de salida y publicación
#
# Los steps de Silver y Gold escriben en <bucket>/_staging/... y solo cuando el
# job termina bien se publican a la ruta viva con `aws s3 sync --delete`. Si un
# job falla a medias, la ruta viva (la que lee Athena) conserva la última
# versión válida.
# ------------------------------------------------------------------------------
IS_SINGLE_BUCKET=0
if [[ "$RAW_BUCKET" == "$BRONZE_BUCKET" && "$BRONZE_BUCKET" == "$SILVER_BUCKET" && "$SILVER_BUCKET" == "$GOLD_BUCKET" ]]; then
  IS_SINGLE_BUCKET=1
fi

# live_uri <bucket> <capa> <subruta>
live_uri() {
  if [[ "$IS_SINGLE_BUCKET" -eq 1 ]]; then
    echo "s3://$1/$2/$3"
  else
    echo "s3://$1/$3"
  fi
}

# staging_uri <bucket> <capa> <subruta>  (espejo de staging_de en s3_paths.py)
staging_uri() {
  if [[ "$IS_SINGLE_BUCKET" -eq 1 ]]; then
    echo "s3://$1/_staging/$2/$3"
  else
    echo "s3://$1/_staging/$3"
  fi
}

# Registro de fuentes y constantes de rutas: de ahí salen las salidas por fuente, así que
# agregar una fuente no obliga a editar este script. FUENTES_JSON permite otro registro.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FUENTES_JSON="${FUENTES_JSON:-$SCRIPT_DIR/../../../config/fuentes.json}"
S3_PATHS_PY="$SCRIPT_DIR/../common/s3_paths.py"

# capa_outputs <capa>: una línea por salida declarada en el registro para esa capa:
# "<VAR_BUCKET> <capa> <subruta> <opcional 0|1> <fuente> <publicacion>".
# \x22 en la regex es la comilla doble (el código va entre comillas simples de bash).
# La subruta se lee de la constante `ruta` en s3_paths.py (_build_path(BUCKET, "capa", "sub")).
capa_outputs() {
  python3 -c '
import json, re, sys
registro, s3_paths, capa = sys.argv[1:4]
constantes = {
    m[1]: (m[2], m[3], m[4])
    for m in re.finditer(
        r"^(\w+) = _build_path\(\s*(\w+),\s*\x22(\w+)\x22,\s*\x22([^\x22]+)\x22",
        open(s3_paths).read(), re.M)
}
for fuente, datos in json.load(open(registro))["fuentes"].items():
    for salida in datos["capas"].get(capa, {}).get("salidas", []):
        bucket, layer, sub = constantes[salida["ruta"]]
        print(bucket, layer, sub, int(salida.get("opcional", False)), fuente, salida["publicacion"])
' "$FUENTES_JSON" "$S3_PATHS_PY" "$1"
}

# Salidas que cada step deja en staging: "<bucket> <capa> <subruta> <opcional 0|1> <fuente|-> <publicacion>".
# Las opcionales (cuarentena) pueden no existir si no hubo filas rechazadas. `fuente` "-" son
# salidas compartidas, siempre de tabla completa.
step_outputs() {
  local var layer sub optional fuente pub
  case "$1" in
    02_clean_silver)
      while read -r var layer sub optional fuente pub; do
        echo "${!var} $layer $sub $optional $fuente $pub"
      done < <(capa_outputs silver)
      echo "$SILVER_BUCKET silver quality_report 0 - completa"
      ;;
    03_feature_gold) echo "$GOLD_BUCKET gold ruc_features 0 - completa" ;;
    04_regional_gold) echo "$GOLD_BUCKET gold regional_summary 0 - completa" ;;
    05_scoring_dataset_gold) echo "$GOLD_BUCKET gold scoring_dataset 0 - completa" ;;
    # Opcionales: sin meses de inferencia (07) o sin modelo (08) el job sale 0 sin escribir nada.
    07_dataset_inferencia) echo "$GOLD_BUCKET gold inference_inputs 1 - completa" ;;
    08_inferencia) echo "$GOLD_BUCKET gold inferencias 1 - completa" ;;
  esac
}

# Alcance de una fuente según PENDING_PERIODS: FULL (env sin definir o fuente=FULL),
# OMITIDA (ausente) o la lista "YYYY-MM,YYYY-MM". La fuente "-" siempre es FULL.
alcance_de() {
  local fuente="$1" token
  if [[ "$fuente" == "-" || -z "${PENDING_PERIODS+x}" ]]; then echo FULL; return; fi
  for token in ${PENDING_PERIODS//;/ }; do
    if [[ "${token%%=*}" == "$fuente" ]]; then echo "${token#*=}"; return; fi
  done
  echo OMITIDA
}

# partitions_of <alcance>: una "anio=Y/mes=M" por periodo (mes sin cero, como bronze/silver).
partitions_of() {
  local p
  for p in ${1//,/ }; do echo "anio=${p%-*}/mes=$((10#${p#*-}))"; done
}

# 0 si el prefijo tiene objetos, 1 si está vacío. `aws s3 ls` sale con 1 cuando no hay
# objetos y con otro código ante un error (credenciales, permisos, red): ese caso aborta,
# porque tratarlo como "vacío" borraría la cuarentena publicada.
s3_prefix_has_objects() {
  local salida rc=0
  salida="$(aws s3 ls "$1/" 2>/dev/null)" || rc=$?
  if (( rc == 0 )); then
    [[ -n "$salida" ]]
  elif (( rc == 1 )); then
    return 1
  else
    echo "✗ ERROR: no se pudo listar ${1}/ (aws s3 ls salió con ${rc}); no se publica ni se borra nada." >&2
    exit 1
  fi
}

clear_staging() {
  local bucket layer sub optional fuente pub
  while read -r bucket layer sub optional fuente pub; do
    [[ -z "$bucket" ]] && continue
    aws s3 rm "$(staging_uri "$bucket" "$layer" "$sub")/" --recursive --only-show-errors >/dev/null 2>&1 || true
  done < <(step_outputs "$1")
}

# sync con reintentos: un fallo de red a mitad dejaría la ruta viva a medias.
sync_con_reintentos() {
  local origen="$1" destino="$2" intento
  for intento in 1 2 3; do
    # --copy-props none: los archivos >8 MB se copian por partes y, por defecto, la CLI
    # pide sus tags (GetObjectTagging, que el rol no tiene); no usamos tags ni metadata.
    if aws s3 sync "${origen}/" "${destino}/" --delete --copy-props none --only-show-errors; then
      return 0
    fi
    echo "WARN: falló el sync a ${destino} (intento ${intento}/3)." >&2
    sleep "${RETRY_BACKOFF_SECONDS}"
  done
  echo "✗ ERROR: la publicación a ${destino} falló; la ruta viva puede estar parcialmente actualizada. Repetir el step (no hay rollback)." >&2
  return 1
}

# Publica staging -> ruta viva. Primero verifica que toda salida obligatoria exista:
# si falta alguna no se toca nada de lo publicado. Alcance por salida (token de su fuente
# en PENDING_PERIODS + la `publicacion` declarada en el registro):
#   FULL, o lista + "completa" -> tabla completa con --delete
#   lista + "particiones"      -> solo anio=Y/mes=M; si la partición no está en staging, se
#                                 borra la del vivo
#   fuente omitida             -> no se toca
publish_step() {
  local step="$1" bucket layer sub optional fuente pub alcance staging live part
  # 03 con GOLD_CORTES explícito: solo se reemplazan esas particiones mes_referencia;
  # los demás cortes publicados (los de entrenamiento) se conservan.
  if [[ "$step" == "03_feature_gold" && -n "${GOLD_CORTES:-}" && "${GOLD_CORTES,,}" != "todas" ]]; then
    staging="$(staging_uri "$GOLD_BUCKET" gold ruc_features)"
    live="$(live_uri "$GOLD_BUCKET" gold ruc_features)"
    for part in ${GOLD_CORTES//,/ }; do
      if ! s3_prefix_has_objects "${staging}/mes_referencia=${part%%:*}"; then
        echo "✗ ERROR: '${step}' terminó sin dejar ${staging}/mes_referencia=${part%%:*}; no se publica nada." >&2
        return 1
      fi
    done
    for part in ${GOLD_CORTES//,/ }; do
      part="mes_referencia=${part%%:*}"
      echo "Publicando ${staging}/${part} -> ${live}/${part}"
      sync_con_reintentos "${staging}/${part}" "${live}/${part}" || return 1
    done
    clear_staging "$step"
    return 0
  fi
  while read -r bucket layer sub optional fuente pub; do
    [[ -z "$bucket" ]] && continue
    alcance="$(alcance_de "$fuente")"
    [[ "$alcance" == "OMITIDA" || "$optional" -ne 0 ]] && continue
    staging="$(staging_uri "$bucket" "$layer" "$sub")"
    if [[ "$alcance" == "FULL" || "$pub" == "completa" ]]; then
      if ! s3_prefix_has_objects "$staging"; then
        echo "✗ ERROR: '${step}' terminó sin dejar ${staging}; no se publica nada." >&2
        return 1
      fi
    fi
  done < <(step_outputs "$step")

  while read -r bucket layer sub optional fuente pub; do
    [[ -z "$bucket" ]] && continue
    alcance="$(alcance_de "$fuente")"
    if [[ "$alcance" == "OMITIDA" ]]; then
      echo "Sin cambios para ${fuente}: no se publica ${sub}"
      continue
    fi
    staging="$(staging_uri "$bucket" "$layer" "$sub")"
    live="$(live_uri "$bucket" "$layer" "$sub")"
    if [[ "$alcance" == "FULL" || "$pub" == "completa" ]]; then
      if s3_prefix_has_objects "$staging"; then
        echo "Publicando ${staging} -> ${live}"
        sync_con_reintentos "$staging" "$live" || return 1
      else
        echo "Sin ${staging} (salida opcional): se limpia ${live}"
        aws s3 rm "${live}/" --recursive --only-show-errors >/dev/null 2>&1 || true
      fi
    else
      for part in $(partitions_of "$alcance"); do
        if s3_prefix_has_objects "${staging}/${part}"; then
          echo "Publicando ${staging}/${part} -> ${live}/${part}"
          sync_con_reintentos "${staging}/${part}" "${live}/${part}" || return 1
        else
          echo "Sin ${staging}/${part}: se limpia ${live}/${part}"
          aws s3 rm "${live}/${part}/" --recursive --only-show-errors >/dev/null 2>&1 || true
        fi
      done
    fi
  done < <(step_outputs "$step")

  clear_staging "$step"
}

# ------------------------------------------------------------------------------
# Dimensionamiento por volumen: el disco local de cada executor (20 GB) es lo que
# se agota primero en los shuffles, así que los executors crecen con los GB del RAW.
#   executors = ceil(RAW_GB / 9), acotado a [MIN_EXECUTORS, MAX_EXECUTORS_CAP]
#   53 GB (volumen actual) -> 6, 263 GB (5x) -> 16 (techo)
# Las particiones de shuffle siguen al mismo volumen: el shuffle medido es 0,41 GB
# (paso 02) y 0,63 GB (paso 03) por GB de RAW, así que 4 por GB deja 100-160 MB por
# partición. Se fija aquí y no con AQE porque el paso 02 cachea su tabla y AQE no
# junta particiones de una tabla cacheada; donde no hay caché, AQE junta las chicas.
#   shuffle.partitions = max(64, RAW_GB * 4); 53 GB -> 212, 263 GB -> 1052
# ------------------------------------------------------------------------------
GB_POR_EXECUTOR=9
PARTICIONES_POR_GB=4

compute_max_executors() {
  local gb="$1" n
  n=$(( (gb + GB_POR_EXECUTOR - 1) / GB_POR_EXECUTOR ))
  (( n < MIN_EXECUTORS )) && n="$MIN_EXECUTORS"
  (( n > MAX_EXECUTORS_CAP )) && n="$MAX_EXECUTORS_CAP"
  echo "$n"
}

# Solo las dos fuentes grandes: el resto del RAW pesa poco y no define el cómputo.
measure_raw_gb() {
  local dataset
  for dataset in padron_ruc ordenes_compra; do
    aws s3 ls "$(live_uri "$RAW_BUCKET" raw "$dataset")/" --recursive --summarize 2>/dev/null || echo FALLO
  done | awk '/^FALLO/ {f = 1} /Total Size:/ {s += $3} END {if (!f && s > 0) printf "%d", (s + 999999999) / 1000000000}'
}

if [[ -z "${RAW_GB:-}" ]]; then
  RAW_GB="$(measure_raw_gb)"
fi
if [[ -n "$RAW_GB" && "$RAW_GB" -ge 1 ]]; then
  MAX_EXECUTORS="$(compute_max_executors "$RAW_GB")"
  particiones=$(( RAW_GB * PARTICIONES_POR_GB ))
  (( particiones < 64 )) && particiones=64
else
  echo "WARN: no se pudo medir el RAW; se usa el techo de executors."
  MAX_EXECUTORS="$MAX_EXECUTORS_CAP"
  particiones=1000
fi
SHUFFLE_PARTITIONS="${SHUFFLE_PARTITIONS:-$particiones}"
echo "RAW: ${RAW_GB:-?} GB -> maxExecutors=${MAX_EXECUTORS} (techo ${MAX_EXECUTORS_CAP}), shuffle.partitions=${SHUFFLE_PARTITIONS}"

# ------------------------------------------------------------------------------
# 4. Ejecución de un step (un intento) y monitoreo
# ------------------------------------------------------------------------------
# show_step_logs <step> <job_run_id> <state>: muestra en el log del CD el stdout del
# driver y un resumen de su stderr (avisos, errores, fin de stages); el stderr completo
# queda plegado. EMR vuelca los logs a S3 unos segundos después de terminar el job.
# Agrega además un resumen al Job Summary de GitHub Actions. Nunca hace fallar el step.
show_step_logs() {
  local step="$1" run_id="$2" state="$3"
  local base="${LOG_URI}applications/${EMR_APPLICATION_ID}/jobs/${run_id}/SPARK_DRIVER"
  local stream tmp i
  local lines_file
  lines_file="$(mktemp)"
  for stream in stdout stderr; do
    tmp="$(mktemp)"
    for i in 1 2 3 4 5 6; do
      if aws s3 cp "${base}/${stream}.gz" - --only-show-errors 2>/dev/null | gunzip -c >"$tmp" 2>/dev/null \
        && [[ -s "$tmp" ]]; then
        break
      fi
      : >"$tmp"
      sleep "${LOG_FETCH_WAIT_SECONDS:-5}"
    done
    if [[ -s "$tmp" ]]; then
      if [[ "$stream" == "stdout" ]]; then
        echo "Driver stdout (${step}, ${run_id}):"
        cat "$tmp"
        cp "$tmp" "$lines_file"
      else
        # stderr es casi todo ruido de Spark: arriba solo lo relevante, el resto plegado.
        echo "Driver stderr, solo avisos, errores y fin de stages (${step}, ${run_id}):"
        grep -E 'WARN|ERROR|Exception|Traceback|(ResultStage|ShuffleMapStage) [0-9]+ .* finished|Job [0-9]+ finished' "$tmp" | tail -n 80 || true
        if [[ "$state" != "SUCCESS" ]]; then
          echo "Últimas 100 líneas del stderr:"
          tail -n 100 "$tmp"
        fi
        echo "::group::Driver stderr completo (${step}, ${run_id})"
        cat "$tmp"
        echo "::endgroup::"
      fi
    else
      echo "INFO: sin ${stream} del driver en ${base}/ (aún no disponible)."
    fi
    rm -f "$tmp"
  done

  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    {
      echo "### ${step} — ${state}"
      echo ""
      echo "Job Run \`${run_id}\`"
      echo ""
      if [[ -s "$lines_file" ]]; then
        echo '```'
        grep -E '^(\[|CALIDAD|SALIDA)' "$lines_file" | tail -n 60 || true
        echo '```'
      fi
      echo ""
    } >>"$GITHUB_STEP_SUMMARY"
  fi
  rm -f "$lines_file"
}

# Job Run en curso (para cancelarlo si el script recibe INT/TERM o pierde el estado).
CURRENT_JOB_RUN_ID=""

# Imprime el estado del Job Run; reintenta ante fallos transitorios de la API
# (throttling, token caducado) en lugar de dar el intento por perdido.
consultar_estado() {
  local intento estado
  for intento in 1 2 3; do
    if estado=$(aws emr-serverless get-job-run \
      --region "${AWS_REGION}" \
      --application-id "${EMR_APPLICATION_ID}" \
      --job-run-id "$1" \
      --query 'jobRun.state' \
      --output text); then
      echo "$estado"
      return 0
    fi
    echo "WARN: no se pudo consultar el Job Run $1 (intento ${intento}/3)." >&2
    sleep "${POLL_INTERVAL_SECONDS}"
  done
  return 1
}

# Cancela el Job Run y espera (acotado) a que deje de escribir: si no, el reintento
# limpiaría staging con el job anterior todavía vivo.
cancelar_job_run() {
  local id="$1" estado i
  aws emr-serverless cancel-job-run \
    --region "${AWS_REGION}" \
    --application-id "${EMR_APPLICATION_ID}" \
    --job-run-id "$id" >/dev/null 2>&1 || true
  for i in $(seq 1 20); do
    estado=$(aws emr-serverless get-job-run \
      --region "${AWS_REGION}" \
      --application-id "${EMR_APPLICATION_ID}" \
      --job-run-id "$id" \
      --query 'jobRun.state' \
      --output text 2>/dev/null) || break
    case "$estado" in
      SUCCESS|FAILED|CANCELLED) break ;;
    esac
    sleep "${POLL_INTERVAL_SECONDS}"
  done
}

al_recibir_senal() {
  echo "✗ Señal recibida: se cancela el Job Run en curso." >&2
  [[ -n "$CURRENT_JOB_RUN_ID" ]] && cancelar_job_run "$CURRENT_JOB_RUN_ID"
  [[ -n "${step:-}" ]] && clear_staging "$step"
  exit 143
}
trap al_recibir_senal INT TERM

# run_step_once <step>: devuelve 0 si el Job Run termina en SUCCESS, 1 en otro caso.
run_step_once() {
  local step="$1"
  local SCRIPT_NAME="${step}.py"
  local ENTRY_POINT="s3://${ARTIFACTS_BUCKET}/${JOBS_PREFIX}/${SCRIPT_NAME}"
  local JOB_NAME="sunat-ssco-${step}"
  local JOB_RUN_ID STATE TIMESTAMP SPARK_PARAMS

  # Parámetros spark-submit: empaquetado común, variables de buckets y dimensionamiento controlado
  SPARK_PARAMS="--py-files ${PY_FILES_URI} \
--conf spark.driver.cores=4 \
--conf spark.driver.memory=14g \
--conf spark.executor.cores=4 \
--conf spark.executor.memory=14g \
--conf spark.dynamicAllocation.enabled=true \
--conf spark.dynamicAllocation.initialExecutors=${MIN_EXECUTORS} \
--conf spark.dynamicAllocation.maxExecutors=${MAX_EXECUTORS} \
--conf spark.sql.shuffle.partitions=${SHUFFLE_PARTITIONS} \
--conf spark.sql.parquet.datetimeRebaseModeInWrite=CORRECTED \
--conf spark.sql.parquet.datetimeRebaseModeInRead=CORRECTED \
--conf spark.sql.parquet.enableVectorizedReader=false \
--conf spark.sql.parquet.mergeSchema=true \
--conf spark.emr-serverless.driverEnv.DATALAKE_BUCKET=${DATALAKE_BUCKET} \
--conf spark.executorEnv.DATALAKE_BUCKET=${DATALAKE_BUCKET} \
--conf spark.emr-serverless.driverEnv.RAW_BUCKET=${RAW_BUCKET} \
--conf spark.executorEnv.RAW_BUCKET=${RAW_BUCKET} \
--conf spark.emr-serverless.driverEnv.BRONZE_BUCKET=${BRONZE_BUCKET} \
--conf spark.executorEnv.BRONZE_BUCKET=${BRONZE_BUCKET} \
--conf spark.emr-serverless.driverEnv.SILVER_BUCKET=${SILVER_BUCKET} \
--conf spark.executorEnv.SILVER_BUCKET=${SILVER_BUCKET} \
--conf spark.emr-serverless.driverEnv.GOLD_BUCKET=${GOLD_BUCKET} \
--conf spark.executorEnv.GOLD_BUCKET=${GOLD_BUCKET} \
--conf spark.emr-serverless.driverEnv.DATASET_VERSION=${DATASET_VERSION:-v1} \
--conf spark.emr-serverless.driverEnv.GOLD_CORTES=${GOLD_CORTES:-todas} \
--conf spark.emr-serverless.driverEnv.MAX_TASA_CUARENTENA_RUC=${MAX_TASA_CUARENTENA_RUC:-0.5}"
  # Alcance incremental de 01/02 (incremental.periodos). Los tokens van separados por ";"
  # porque el espacio parte los argumentos de sparkSubmitParameters; incremental.py acepta ambos.
  if [[ -n "${PENDING_PERIODS:-}" ]]; then
    SPARK_PARAMS+=" --conf spark.emr-serverless.driverEnv.PENDING_PERIODS=${PENDING_PERIODS// /;}"
  fi
  # Corrida del pipeline: bronze la guarda como linaje (bronze_io.run_id).
  if [[ -n "${GITHUB_RUN_ID:-}" ]]; then
    SPARK_PARAMS+=" --conf spark.emr-serverless.driverEnv.GITHUB_RUN_ID=${GITHUB_RUN_ID}"
  fi
  # Mes de referencia de 04_regional_gold: solo si se define (por defecto usa el último).
  if [[ -n "${ANIO_REFERENCIA_REGIONAL:-}" ]]; then
    SPARK_PARAMS+=" --conf spark.emr-serverless.driverEnv.ANIO_REFERENCIA_REGIONAL=${ANIO_REFERENCIA_REGIONAL}"
  fi
  if [[ -n "${MES_REFERENCIA_REGIONAL:-}" ]]; then
    SPARK_PARAMS+=" --conf spark.emr-serverless.driverEnv.MES_REFERENCIA_REGIONAL=${MES_REFERENCIA_REGIONAL}"
  fi

  # Iniciar Job Run en EMR Serverless
  JOB_RUN_ID=$(aws emr-serverless start-job-run \
    --region "${AWS_REGION}" \
    --application-id "${EMR_APPLICATION_ID}" \
    --execution-role-arn "${EMR_EXECUTION_ROLE_ARN}" \
    --name "${JOB_NAME}" \
    ${STEP_TIMEOUT_MINUTES:+--execution-timeout-minutes "${STEP_TIMEOUT_MINUTES}"} \
    --job-driver "{
      \"sparkSubmit\": {
        \"entryPoint\": \"${ENTRY_POINT}\",
        \"sparkSubmitParameters\": \"${SPARK_PARAMS}\"
      }
    }" \
    --configuration-overrides "{
      \"monitoringConfiguration\": {
        \"s3MonitoringConfiguration\": {
          \"logUri\": \"${LOG_URI}\"
        }
      }
    }" \
    --query 'jobRunId' \
    --output text) || { echo "✗ No se pudo lanzar el Job Run de '${step}'." >&2; return 1; }

  echo "Job Run ID asignado: ${JOB_RUN_ID}"
  CURRENT_JOB_RUN_ID="$JOB_RUN_ID"
  echo "Esperando finalización (sondeo cada ${POLL_INTERVAL_SECONDS}s)..."

  # Tope propio del sondeo: el de EMR (execution-timeout) + 10 min de margen.
  local inicio="$SECONDS" tope=$(( ${STEP_TIMEOUT_MINUTES:-720} * 60 + 600 ))

  # Bucle de sondeo hasta estado terminal
  while true; do
    if (( SECONDS - inicio > tope )); then
      echo "✗ El Job Run ${JOB_RUN_ID} superó el tope de ${tope}s; se cancela." >&2
      cancelar_job_run "$JOB_RUN_ID"
      CURRENT_JOB_RUN_ID=""
      return 1
    fi
    STATE=$(consultar_estado "$JOB_RUN_ID") || {
      echo "✗ No se pudo consultar el estado del Job Run ${JOB_RUN_ID}; se cancela para no dejar dos escritores." >&2
      cancelar_job_run "$JOB_RUN_ID"
      CURRENT_JOB_RUN_ID=""
      return 1
    }

    TIMESTAMP=$(date '+%Y-%m-%d %H:%M:%S')
    echo "[${TIMESTAMP}] Step: ${step} | Estado: ${STATE}"

    case "${STATE}" in
      SUCCESS)
        CURRENT_JOB_RUN_ID=""
        echo "✓ Step '${step}' completado con éxito."
        show_step_logs "$step" "$JOB_RUN_ID" "$STATE"
        return 0
        ;;
      FAILED|CANCELLED|CANCELLING)
        CURRENT_JOB_RUN_ID=""
        echo "✗ El step '${step}' terminó con estado '${STATE}'." >&2
        echo "Detalles del error:" >&2
        aws emr-serverless get-job-run \
          --region "${AWS_REGION}" \
          --application-id "${EMR_APPLICATION_ID}" \
          --job-run-id "${JOB_RUN_ID}" \
          --query 'jobRun.stateDetails' \
          --output text 2>/dev/null || true
        echo "Revisar logs en: ${LOG_URI}applications/${EMR_APPLICATION_ID}/jobs/${JOB_RUN_ID}/" >&2
        show_step_logs "$step" "$JOB_RUN_ID" "$STATE"
        return 1
        ;;
      SUBMITTED|PENDING|SCHEDULED|RUNNING)
        sleep "${POLL_INTERVAL_SECONDS}"
        ;;
      *)
        echo "Estado inesperado '${STATE}'. Reintentando en ${POLL_INTERVAL_SECONDS}s..."
        sleep "${POLL_INTERVAL_SECONDS}"
        ;;
    esac
  done
}

# ------------------------------------------------------------------------------
# 5. Ejecución secuencial con reintentos
# ------------------------------------------------------------------------------
CURRENT_STEP=0

for step in "${STEPS[@]}"; do
  CURRENT_STEP=$((CURRENT_STEP + 1))

  echo ""
  echo "------------------------------------------------------------------------"
  echo "[${CURRENT_STEP}/${TOTAL_STEPS}] Lanzando: ${step}"
  echo "------------------------------------------------------------------------"

  # PENDING_PERIODS vacío (definido): el planner no dejó nada pendiente en esta etapa.
  if [[ ( "$step" == "01_ingest_bronze" || "$step" == "02_clean_silver" ) \
        && -n "${PENDING_PERIODS+x}" && -z "${PENDING_PERIODS// /}" ]]; then
    echo "PENDING_PERIODS vacío: '${step}' se omite."
    continue
  fi

  ok=0
  for attempt in $(seq 1 "${STEP_MAX_ATTEMPTS}"); do
    echo "Intento ${attempt}/${STEP_MAX_ATTEMPTS} de '${step}'"
    # Un intento fallido pudo dejar archivos a medias en staging.
    clear_staging "$step"
    if run_step_once "$step"; then
      ok=1
      break
    fi
    if [[ "$attempt" -lt "$STEP_MAX_ATTEMPTS" ]]; then
      echo "Reintentando '${step}' en ${RETRY_BACKOFF_SECONDS}s..."
      sleep "${RETRY_BACKOFF_SECONDS}"
    fi
  done

  if [[ "$ok" -ne 1 ]]; then
    echo "✗ ERROR: '${step}' falló tras ${STEP_MAX_ATTEMPTS} intento(s)." >&2
    echo "  La ruta publicada no se modificó: Athena sigue sirviendo la última versión válida." >&2
    clear_staging "$step"
    exit 1
  fi

  publish_step "$step" || exit 1
done

echo ""
echo "========================================================================"
echo "Pipeline completado con éxito: Todos los ${TOTAL_STEPS} step(s) finalizaron en SUCCESS."
echo "========================================================================"
