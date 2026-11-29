"""Script principal de entrenamiento del modelo SSCO con Spark MLlib (Tarea A4).

Compatible con:
- Ejecución local y pruebas unitarias (Spark en modo local).
- SageMaker Training Job en modo script (una instancia, Spark local).
- Publicación de métricas CloudWatch (Contrato C5).
- Exportación de predicciones (Contrato C2) y run_record NDJSON (Contrato C3).
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import shutil
import sys
import tarfile
import tempfile
import time
from typing import Any

import numpy as np
from sklearn.metrics import average_precision_score

# Imports de módulos internos de models
try:
    from src.models.evaluation.metrics import positivos_esperados_top_k
    from src.models.explainability import (
        extraer_coeficientes_lr,
        extraer_importancias,
        extraer_reglas_dt,
        nombres_features,
    )
    from src.models.export_outputs import exportar_predicciones_y_run_record
except ImportError:
    from evaluation.metrics import (  # type: ignore[no-redef]
        positivos_esperados_top_k,
    )
    from explainability import (  # type: ignore[no-redef]
        extraer_coeficientes_lr,
        extraer_importancias,
        extraer_reglas_dt,
        nombres_features,
    )
    from export_outputs import (  # type: ignore[no-redef]
        exportar_predicciones_y_run_record,
    )


def _target_encoding() -> Any:
    """Módulo del target encoding; se importa al usarlo porque necesita pyspark.

    El orquestador importa este archivo para lanzar SageMaker desde un entorno sin Spark.
    """
    try:
        from src.models import target_encoding
    except ImportError:
        import target_encoding  # type: ignore[import-not-found,no-redef]
    return target_encoding


# Variables monetarias y de conteo asimétricas (log1p). El resto de numéricas
# (porcentajes, binarias, índices) solo se imputa (y se estandariza en LR).
COLS_LOG1P = {
    "monto_total_soles",
    "monto_mediano_soles",
    "monto_maximo_soles",
    "n_ordenes",
    "total_ordenes_validas",
    "n_entidades_distintas",
    "antiguedad_contratacion_estado_dias",
    "nro_trabajadores",
    "monto_por_trabajador",
}

# Tope de categorías por variable (D-A4): ~25 departamentos, ~30 el resto (CIIU, etc.).
# La última categoría junta las infrecuentes y las no vistas en el ajuste.
MAX_CATEGORIAS = {"departamento": 25}
MAX_CATEGORIAS_DEFAULT = 30
CUANTIL_WINSOR = 0.995

# Target encoding: tasa suavizada (m-estimate) de SSCO por categoría.
TE_M = 100
TE_ENTRADAS = ["ciiu_principal", "departamento", "ruc", "ruc_correlativo"]
TE_NOMBRES = ["te_ciiu", "te_ciiu_depto", "te_cohorte_ruc"]

MODELOS = ["LR", "DT", "RF", "GBT"]

# Árboles de RF y GBT: tramos por variable continua (MLlib usa 32 por defecto).
MAX_BINS_ENSAMBLES = 128
GRILLAS_POR_DEFECTO: dict[str, dict[str, list[Any]]] = {
    "LR": {"regParam": [2.4e-4, 7.2e-5, 2.4e-5, 7.2e-6]},
    "DT": {"maxDepth": [5, 6, 8], "minInstancesPerNode": [50, 200]},
    "RF": {
        "numTrees": [300],
        "maxDepth": [20],
        "minInstancesPerNode": [20, 50, 100],
        "featureSubsetStrategy": ["onethird", "0.5"],
    },
    "GBT": {
        "maxIter": [200],
        "stepSize": [0.05, 0.1],
        "maxDepth": [4, 5],
        "minInstancesPerNode": [100],
    },
}


def crear_sesion_spark() -> Any:
    """Sesión local con ~75 % de la RAM para el driver (SageMaker: una sola instancia)."""
    if not os.environ.get("JAVA_HOME") and shutil.which("java") is None:
        import jdk4py  # Java 17 por pip: el contenedor sklearn de SageMaker no trae Java

        os.environ["JAVA_HOME"] = str(jdk4py.JAVA_HOME)
    from pyspark.sql import SparkSession

    memoria = os.environ.get("SPARK_DRIVER_MEMORY")
    if not memoria:
        sysconf: Any = getattr(os, "sysconf", None)  # no existe en Windows
        try:
            total = sysconf("SC_PAGE_SIZE") * sysconf("SC_PHYS_PAGES")
            memoria = f"{max(1, int(total * 0.75 / 2**30))}g"
        except (TypeError, ValueError, OSError):
            memoria = "4g"
    nucleos = os.cpu_count() or 2
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("ssco-train")
        .config("spark.driver.memory", memoria)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", str(max(8, 2 * nucleos)))
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    # Sin directorio de checkpoint, GBT con 200 iteraciones da StackOverflowError.
    spark.sparkContext.setCheckpointDir(tempfile.mkdtemp(prefix="ssco-ckpt-"))
    return spark


def parse_args(args_list: list[str] | None = None) -> argparse.Namespace:
    """Parsea argumentos de línea de comandos para el entrenamiento."""
    parser = argparse.ArgumentParser(
        description="Entrenamiento Modelo Base SSCO - Spark MLlib"
    )
    parser.add_argument(
        "--train_dir", type=str, default=os.getenv("SM_CHANNEL_TRAIN", "./data/input")
    )
    parser.add_argument(
        "--model_dir", type=str, default=os.getenv("SM_MODEL_DIR", "./data/model")
    )
    parser.add_argument(
        "--output_dir",
        type=str,
        default=os.getenv("SM_OUTPUT_DATA_DIR", "./data/output"),
    )
    parser.add_argument(
        "--run_id", type=str, required=True, help="Identificador único de la corrida"
    )
    parser.add_argument("--model_name", type=str, choices=MODELOS, required=True)
    parser.add_argument("--variant", type=str, choices=["V1", "V2"], default="V2")
    parser.add_argument("--usa_pesos", type=str, choices=["si", "no"], default="si")
    parser.add_argument("--dataset_version", type=str, default="v1")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--neg_ratio",
        type=int,
        default=0,
        help="Negativos por positivo que se muestrean en lo que se ajusta (0 = todos)",
    )
    parser.add_argument("--ruta_salida_predicciones", type=str, default="")
    parser.add_argument("--ruta_salida_run_record", type=str, default="")
    parser.add_argument(
        "--param_grid_json",
        type=str,
        default="",
        help="JSON con la grilla de hiperparámetros (nombres de MLlib)",
    )

    if args_list is not None:
        return parser.parse_args(args_list)
    return parser.parse_args()


def cargar_datos(spark: Any, train_dir: str) -> Any:
    """Carga el dataset Parquet (archivo o directorio, con subcarpetas) como DataFrame."""
    if not os.path.exists(train_dir) and not train_dir.startswith("s3"):
        raise FileNotFoundError(
            f"No se encontraron archivos Parquet válidos en: {train_dir}"
        )
    return spark.read.option("recursiveFileLookup", "true").parquet(train_dir)


def seleccionar_columnas(df: Any, variant: str) -> tuple[list[str], list[str]]:
    """Determina las columnas numéricas y categóricas según el esquema y variante."""
    from pyspark.sql import functions as F

    candidatos_num = [
        "monto_total_soles",
        "monto_mediano_soles",
        "monto_maximo_soles",
        "n_ordenes",
        "total_ordenes_validas",
        "n_entidades_distintas",
        "pct_monto_en_entidad_principal",
        "pct_ordenes_anuladas",
        "antiguedad_contratacion_estado_dias",
        "nro_trabajadores",
        "nrotrab_disponible",
        "sin_trabajadores",
        "monto_por_trabajador",
        "informalidad_epen_departamento",
        "ruc_correlativo",
        "meses_en_padron",
        "nuevo_en_periodo",
        "meses_hueco",
        "cambio_tipo_facturacion",
        "cambio_estado",
        "see_afiliado",
        "see_antiguedad_dias",
        "see_n_tipos",
        "see_factura_portal",
        "see_boleta_portal",
        "see_sistema_propio",
        "see_solo_honorarios",
    ]
    num_cols = [c for c in candidatos_num if c in df.columns]

    candidatos_cat = [
        "ciiu_principal",
        "actividad_economica_principal",
        "departamento",
        "tipo_contribuyente",
        "ruc_prefijo",
        "tipo_facturacion",
        "tipo_contabilidad",
    ]
    if variant == "V1":
        candidatos_cat.extend(["Estado", "Condicion"])
    cat_cols = [c for c in candidatos_cat if c in df.columns]

    # Una columna 100% nula no aporta nada: se excluye en vez de entrar en silencio.
    todas = num_cols + cat_cols
    conteos = (
        df.agg(*[F.count(F.col(c)).alias(c) for c in todas]).first() if todas else {}
    )
    vacias = [c for c in todas if not conteos[c]]
    for c in vacias:
        print(f"[WARN] Feature {c} llega 100% nula: se excluye del modelo")
    num_cols = [c for c in num_cols if c not in vacias]
    cat_cols = [c for c in cat_cols if c not in vacias]
    return num_cols, cat_cols


def agregar_target_encoding(df: Any, fold_te: Any, m: float = TE_M) -> tuple[Any, dict]:
    """Agrega te_* sin fuga: misma fórmula que codificar_fuera_de_fold del job 06.

    `fold_te` dice qué filas cuentan: fold >= 0 aporta a las tasas y recibe la tasa de
    los otros folds (fuera de fold); fold -1 (validación de la ronda, test) recibe la
    tasa con todas las filas que cuentan. Categoría nula o nueva: la prevalencia.
    Devuelve también las tablas completas (fold -1). El modelo guardado aplica las mismas
    tasas con TargetEncoderModel (target_encoding.py).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    df = df.withColumn("_fte", fold_te)
    cuentan = df.filter(F.col("_fte") >= 0)
    prev = cuentan.agg(F.avg(F.col("label").cast("double"))).first()[0] or 0.0
    tablas: dict[str, Any] = {"prevalencia": float(prev), "m": m}
    for nombre, clave in _target_encoding().claves_te():
        por_fold = cuentan.groupBy(clave.alias("_k"), "_fte").agg(
            F.count("*").alias("_n_f"), F.sum("label").alias("_p_f")
        )
        w = Window.partitionBy("_k")
        por_fold = por_fold.withColumn("_n_t", F.sum("_n_f").over(w)).withColumn(
            "_p_t", F.sum("_p_f").over(w)
        )
        completa = por_fold.select(
            "_k",
            F.lit(-1).cast("int").alias("_fte"),
            F.col("_n_t").alias("_n"),
            F.col("_p_t").alias("_p"),
        ).dropDuplicates(["_k"])
        tabla = por_fold.select(
            "_k",
            F.col("_fte").cast("int"),
            (F.col("_n_t") - F.col("_n_f")).alias("_n"),
            (F.col("_p_t") - F.col("_p_f")).alias("_p"),
        ).unionByName(completa)
        tablas[nombre] = completa.drop("_fte")
        df = (
            df.withColumn("_k", clave)
            .join(F.broadcast(tabla), on=["_k", "_fte"], how="left")
            .withColumn(
                nombre,
                (
                    (F.coalesce(F.col("_p"), F.lit(0)) + F.lit(m * prev))
                    / (F.coalesce(F.col("_n"), F.lit(0)) + F.lit(m))
                ).cast("double"),
            )
            .drop("_k", "_n", "_p")
        )
    return df.drop("_fte"), tablas


def submuestrear(df: Any, neg_ratio: int, seed: int) -> Any:
    """Todos los positivos y ~neg_ratio negativos por positivo (con semilla)."""
    from pyspark.sql import functions as F

    if neg_ratio <= 0:
        return df
    n_pos = df.filter(F.col("label") == 1).count()
    n_neg = df.filter(F.col("label") == 0).count()
    frac = min(1.0, neg_ratio * n_pos / n_neg) if n_neg else 1.0
    return df.filter((F.col("label") == 1) | (F.rand(seed) < frac))


def agregar_pesos(df: Any, moderado: bool = False) -> Any:
    """Pesos de clase sobre la muestra que se ajusta.

    Balanceado: n / (2 · n_clase). Moderado (RF y GBT): el positivo pesa la raíz del
    desbalance y el negativo 1; la muestra ya viene submuestreada, así que balancear
    del todo encima pesaría cada positivo ~200 veces.
    """
    from pyspark.sql import functions as F

    n = df.count()
    n_pos = df.filter(F.col("label") == 1).count()
    n_neg = n - n_pos
    if moderado:
        w_pos = (n_neg / n_pos) ** 0.5 if n_pos else 1.0
        w_neg = 1.0
    else:
        w_pos = n / (2.0 * n_pos) if n_pos else 1.0
        w_neg = n / (2.0 * n_neg) if n_neg else 1.0
    return df.withColumn(
        "peso", F.when(F.col("label") == 1, w_pos).otherwise(w_neg).cast("double")
    )


def construir_preprocesamiento(
    df_ajuste: Any,
    num_cols: list[str],
    cat_cols: list[str],
    te_cols: list[str],
    es_lr: bool,
) -> Any:
    """Pipeline de MLlib (sin ajustar) cuyas constantes salen solo de `df_ajuste`.

    Banderas de nulo, winsor p99.5 (solo LR; un tope <= 0 no recorta), log1p, mediana,
    tope de categorías (la última junta infrecuentes y no vistas) y, en LR, one-hot y
    estandarización. Los árboles reciben el índice de la categoría y VectorIndexer marca
    como categórica toda variable con pocos valores. La columna de salida es `features`.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import (
        Imputer,
        OneHotEncoder,
        SQLTransformer,
        StandardScaler,
        StringIndexer,
        VectorAssembler,
        VectorIndexer,
    )
    from pyspark.sql import functions as F

    log_cols = [c for c in num_cols if c in COLS_LOG1P]
    con_nulos = []
    if num_cols:
        nulos = df_ajuste.agg(
            *[F.sum(F.col(c).isNull().cast("int")).alias(c) for c in num_cols]
        ).first()
        con_nulos = [c for c in num_cols if nulos[c]]
    topes: dict[str, float] = {}
    if es_lr and log_cols:
        cuantiles = df_ajuste.approxQuantile(log_cols, [CUANTIL_WINSOR], 0.001)
        topes = {c: q[0] for c, q in zip(log_cols, cuantiles) if q and q[0] > 0}

    exprs = ["*"]
    exprs += [f"CAST(`{c}` IS NULL AS DOUBLE) AS `{c}__nulo`" for c in con_nulos]
    for c in num_cols:
        x = f"CAST(`{c}` AS DOUBLE)"
        if c in topes:
            tope = f"CAST('{topes[c]!r}' AS DOUBLE)"
            x = f"CASE WHEN {x} > {tope} THEN {tope} ELSE {x} END"
        if c in COLS_LOG1P:
            # CASE y no greatest/least: esas funciones ignoran los nulos.
            x = f"CASE WHEN {x} IS NULL THEN NULL WHEN {x} < 0 THEN 0.0 ELSE LOG1P({x}) END"
        exprs.append(f"{x} AS `{c}__num`")
    exprs += [
        f"COALESCE(CAST(`{c}` AS STRING), 'DESCONOCIDO') AS `{c}__txt`"
        for c in cat_cols
    ]
    stages: list[Any] = [
        SQLTransformer(statement=f"SELECT {', '.join(exprs)} FROM __THIS__")
    ]

    if num_cols:
        stages.append(
            Imputer(
                strategy="median",
                inputCols=[f"{c}__num" for c in num_cols],
                outputCols=[f"{c}__imp" for c in num_cols],
            )
        )
    if cat_cols:
        stages.append(
            StringIndexer(
                inputCols=[f"{c}__txt" for c in cat_cols],
                outputCols=[f"{c}__idx" for c in cat_cols],
                stringOrderType="frequencyDesc",
                handleInvalid="keep",
            )
        )
        # El one-hot con handleInvalid="keep" suma un slot extra (categoría no vista
        # cuando hay pocas categorías); por eso el tope es -2: así el total de columnas
        # no pasa de MAX_CATEGORIAS y el último índice agrupa las infrecuentes.
        tope_sql = ", ".join(
            f"CAST(LEAST(`{c}__idx`, {MAX_CATEGORIAS.get(c, MAX_CATEGORIAS_DEFAULT) - 2}) AS DOUBLE)"
            f" AS `{c}__cap`"
            for c in cat_cols
        )
        stages.append(SQLTransformer(statement=f"SELECT *, {tope_sql} FROM __THIS__"))
    if cat_cols and es_lr:
        stages.append(
            OneHotEncoder(
                inputCols=[f"{c}__cap" for c in cat_cols],
                outputCols=[f"{c}__ohe" for c in cat_cols],
                dropLast=False,
                handleInvalid="keep",
            )
        )
    entradas = (
        [f"{c}__imp" for c in num_cols]
        + [f"{c}__nulo" for c in con_nulos]
        + [f"{c}__ohe" if es_lr else f"{c}__cap" for c in cat_cols]
        + te_cols
    )
    stages.append(VectorAssembler(inputCols=entradas, outputCol="features_raw"))
    if not es_lr:
        # Categorías nativas: menos columnas que el one-hot y cortes por grupos.
        stages.append(
            VectorIndexer(
                inputCol="features_raw",
                outputCol="features",
                maxCategories=MAX_CATEGORIAS_DEFAULT,
                handleInvalid="keep",
            )
        )
    else:
        stages.append(
            StandardScaler(
                inputCol="features_raw",
                outputCol="features",
                withMean=True,
                withStd=True,
            )
        )
    return Pipeline(stages=stages)


def construir_clasificador(model_name: str, seed: int, usa_pesos: bool) -> Any:
    """Clasificador de MLlib de la familia pedida (sin hiperparámetros de grilla)."""
    from pyspark.ml.classification import (
        DecisionTreeClassifier,
        GBTClassifier,
        LogisticRegression,
        RandomForestClassifier,
    )

    comunes: dict[str, Any] = {"featuresCol": "features", "labelCol": "label"}
    if usa_pesos:
        comunes["weightCol"] = "peso"
    if model_name == "LR":
        # Las features ya llegan estandarizadas (StandardScaler).
        return LogisticRegression(standardization=False, maxIter=200, **comunes)
    if model_name == "DT":
        return DecisionTreeClassifier(seed=seed, **comunes)
    if model_name == "RF":
        return RandomForestClassifier(
            seed=seed,
            featureSubsetStrategy="sqrt",
            maxBins=MAX_BINS_ENSAMBLES,
            **comunes,
        )
    return GBTClassifier(seed=seed, maxBins=MAX_BINS_ENSAMBLES, **comunes)


def combinaciones(grilla: dict[str, list[Any]]) -> list[dict[str, Any]]:
    """Producto cartesiano de la grilla, en el orden de sus claves."""
    claves = list(grilla)
    return [dict(zip(claves, vals)) for vals in itertools.product(*grilla.values())]


def _scores(df_pred: Any) -> tuple[np.ndarray, np.ndarray]:
    """(label, probabilidad de la clase 1) traídos al driver."""
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    pdf = df_pred.select(
        F.col("label").cast("int").alias("y"),
        vector_to_array(F.col("probability"))[1].alias("p"),
    ).toPandas()
    return pdf["y"].to_numpy(), pdf["p"].to_numpy(dtype=float)


def ap_y_recall_1pct(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    """AP y recall esperado en el 1 % de filas con mayor score."""
    n_pos = int(np.sum(y == 1))
    if n_pos == 0:
        return {"ap": 0.0, "recall_1pct": 0.0}
    k = int(np.ceil(0.01 * len(y)))
    return {
        "ap": float(average_precision_score(y, p)),
        "recall_1pct": positivos_esperados_top_k(y, p, k) / n_pos,
    }


def indice_mejor(cv_res: dict[str, Any]) -> int:
    """Combinación con mayor recall al 1 % medio en CV; en empate, mayor PR-AUC medio."""
    orden = np.lexsort(
        (
            -np.asarray(cv_res["mean_test_ap"]),
            -np.asarray(cv_res["mean_test_recall_1pct"]),
        )
    )
    return int(orden[0])


def _cargar_grilla(args: argparse.Namespace) -> dict[str, list[Any]]:
    grilla = dict(GRILLAS_POR_DEFECTO[args.model_name])
    if args.param_grid_json:
        try:
            custom = json.loads(args.param_grid_json)
            if isinstance(custom, str):  # SageMaker puede codificar dos veces
                custom = json.loads(custom)
            if isinstance(custom, dict) and custom:
                grilla = {str(k).replace("model__", ""): v for k, v in custom.items()}
                print(
                    f"[INFO] Grilla de hiperparámetros personalizada cargada: {grilla}"
                )
        except (json.JSONDecodeError, TypeError, ValueError) as e:
            print(
                f"[WARN] Error parseando param_grid_json: {e}. Se mantiene la grilla."
            )
    return {k: v if isinstance(v, list) else [v] for k, v in grilla.items()}


def empaquetar_modelo_sagemaker(model_dir: str) -> str:
    """Empaqueta el PipelineModel (con el target encoding dentro) en model.tar.gz."""
    tar_path = os.path.join(model_dir, "model.tar.gz")
    with tarfile.open(tar_path, "w:gz") as tar:
        tar.add(os.path.join(model_dir, "spark_model"), arcname="spark_model")
    return tar_path


def guardar_modelo(model_dir: str, modelo: Any) -> None:
    """Guarda el PipelineModel de MLlib en model_dir y lo empaqueta."""
    os.makedirs(model_dir, exist_ok=True)
    modelo.write().overwrite().save(os.path.join(model_dir, "spark_model"))
    empaquetar_modelo_sagemaker(model_dir)


def main(args_list: list[str] | None = None) -> int:
    """Función de entrada para el flujo de entrenamiento."""
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F

    start_time = time.time()
    args = parse_args(args_list)
    print(f"[INFO] Iniciando entrenamiento SSCO Run ID: {args.run_id}")
    print(
        f"[INFO] Parametros: Modelo={args.model_name}, Variante={args.variant}, Pesos={args.usa_pesos}"
    )
    spark = crear_sesion_spark()
    es_lr = args.model_name == "LR"
    usa_pesos = args.usa_pesos == "si"

    # 1. Carga y selección de columnas
    df = cargar_datos(spark, args.train_dir).withColumn(
        "label", F.col("label").cast("double")
    )
    num_cols, cat_cols = seleccionar_columnas(df, args.variant)
    train = df.filter(F.col("split") == "train")
    folds = sorted(
        r[0]
        for r in train.select("fold").distinct().collect()
        if r[0] is not None and r[0] >= 0
    )
    con_te = all(c in df.columns for c in TE_ENTRADAS) and len(folds) >= 2
    if len(folds) < 2:
        # Sin folds no hay CV por bloques ni tasas fuera de fold: 5 folds por hash del RUC.
        print(
            "[WARN] Menos de 2 folds en train: CV por hash del RUC y sin target encoding"
        )
        df = df.withColumn(
            "fold",
            F.when(F.col("split") == "train", F.abs(F.hash("ruc")) % 5).otherwise(-1),
        )
        train = df.filter(F.col("split") == "train")
        folds = sorted(r[0] for r in train.select("fold").distinct().collect())
    te_cols = TE_NOMBRES if con_te else []
    train = train.cache()

    n_train = train.count()
    n_pos_train = train.filter(F.col("label") == 1).count()
    print(f"[METRIC] n_train={n_train}")
    print(f"[METRIC] n_pos_train={n_pos_train}")

    grilla = _cargar_grilla(args)
    combos = combinaciones(grilla)
    clasificador = construir_clasificador(args.model_name, args.seed, usa_pesos)

    ensamble = args.model_name in ("RF", "GBT")

    def _preparar(ajuste: Any) -> Any:
        ajuste = submuestrear(ajuste, args.neg_ratio, args.seed)
        if usa_pesos:
            ajuste = agregar_pesos(ajuste, moderado=ensamble)
        return ajuste

    # 2. CV por bloques: en la ronda que valida el fold j, esas filas valen fold -1
    # para el target encoding; solo se submuestrea lo que se ajusta.
    por_combo: list[dict[str, list[float]]] = [
        {"ap": [], "recall_1pct": []} for _ in combos
    ]
    for j in folds:
        fold_te = F.when(F.col("fold") != j, F.col("fold")).otherwise(F.lit(-1))
        ronda = agregar_target_encoding(train, fold_te)[0].cache() if con_te else train
        ajuste = _preparar(ronda.filter(F.col("fold") != j)).cache()
        valida = ronda.filter(F.col("fold") == j)
        prep = construir_preprocesamiento(
            ajuste, num_cols, cat_cols, te_cols, es_lr
        ).fit(ajuste)
        X_ajuste = prep.transform(ajuste).cache()
        X_valida = prep.transform(valida).cache()
        for i, combo in enumerate(combos):
            modelo = clasificador.copy().setParams(**combo).fit(X_ajuste)
            y, p = _scores(modelo.transform(X_valida))
            m = ap_y_recall_1pct(y, p)
            por_combo[i]["ap"].append(m["ap"])
            por_combo[i]["recall_1pct"].append(m["recall_1pct"])
            print(
                f"[INFO] fold={j} {combo} ap={m['ap']:.4f} recall_1pct={m['recall_1pct']:.4f}"
            )
        for d in (X_ajuste, X_valida, ajuste):
            d.unpersist()
        if con_te:
            ronda.unpersist()

    cv_res: dict[str, Any] = {
        "params": combos,
        "mean_test_ap": [float(np.mean(c["ap"])) for c in por_combo],
        "std_test_ap": [float(np.std(c["ap"])) for c in por_combo],
        "mean_test_recall_1pct": [float(np.mean(c["recall_1pct"])) for c in por_combo],
        "std_test_recall_1pct": [float(np.std(c["recall_1pct"])) for c in por_combo],
    }
    best_index = indice_mejor(cv_res)
    best_params = combos[best_index]

    # 3. Modelo final: target encoding con el split original y ajuste sobre la muestra
    # completa de train.
    if con_te:
        fold_final = F.when(F.col("split") == "train", F.col("fold")).otherwise(
            F.lit(-1)
        )
        df_final, _ = agregar_target_encoding(df, fold_final)
    else:
        df_final = df
    df_final = df_final.cache()
    ajuste = _preparar(df_final.filter(F.col("split") == "train")).cache()
    n_muestra = ajuste.count()
    if args.neg_ratio > 0:
        print(f"[METRIC] n_train_muestra={n_muestra}")
    prep = construir_preprocesamiento(ajuste, num_cols, cat_cols, te_cols, es_lr).fit(
        ajuste
    )
    X_ajuste = prep.transform(ajuste)
    modelo_clf = clasificador.copy().setParams(**best_params).fit(X_ajuste)
    modelo_final = PipelineModel(stages=[*prep.stages, modelo_clf])
    # El modelo guardado lleva el target encoding como primera etapa (mismas tasas que
    # recibe test), para puntuar datos nuevos con solo load + transform.
    modelo_guardado = modelo_final
    if con_te:
        cuentan = df.filter((F.col("split") == "train") & (F.col("fold") >= 0))
        te_model = _target_encoding().TargetEncoderMEstimate(m=TE_M).fit(cuentan)
        modelo_guardado = PipelineModel(stages=[te_model, *modelo_final.stages])
    n_features_trans = int(modelo_clf.numFeatures)
    print(f"[METRIC] n_features_transformadas={n_features_trans}")

    # 4. Métricas de CV y de entrenamiento
    cv_mean = cv_res["mean_test_ap"][best_index]
    cv_folds_scores = [float(x) for x in por_combo[best_index]["ap"]]
    for f_score in cv_folds_scores:
        print(f"[METRIC] cv_pr_auc_fold={f_score:.4f}")
    print(f"[METRIC] cv_pr_auc_mean={cv_mean:.4f}")
    cv_recall_1pct_mean = cv_res["mean_test_recall_1pct"][best_index]
    cv_recall_1pct_std = cv_res["std_test_recall_1pct"][best_index]
    print(f"[METRIC] cv_recall_1pct_mean={cv_recall_1pct_mean:.4f}")

    from pyspark.ml.functions import vector_to_array

    columnas_salida = [
        c
        for c in ("ruc", "label", "split", "departamento", "contrata_con_estado")
        if c in df_final.columns
    ]
    pred = modelo_final.transform(df_final).select(
        *columnas_salida, vector_to_array(F.col("probability"))[1].alias("score")
    )
    df_all = pred.toPandas()
    scores = df_all.pop("score").to_numpy(dtype=float)
    es_train = (df_all["split"] == "train").to_numpy()
    train_pr_auc = float(
        average_precision_score(df_all["label"].to_numpy()[es_train], scores[es_train])
    )
    print(f"[METRIC] train_pr_auc={train_pr_auc:.4f}")

    elapsed_time = round(time.time() - start_time, 2)
    print(f"[METRIC] train_seconds={elapsed_time:.2f}")
    print(f"[INFO] Hiperparametros ganadores: {best_params}")

    # 5. Artefactos del modelo, predicciones (C2) y run record (C3)
    guardar_modelo(args.model_dir, modelo_guardado)
    exportar_predicciones_y_run_record(
        df_all=df_all,
        scores=scores,
        args=args,
        cv_mean=cv_mean,
        cv_folds_scores=cv_folds_scores,
        train_pr_auc=train_pr_auc,
        n_features_trans=n_features_trans,
        elapsed_time=elapsed_time,
        best_params=best_params,
        grilla_probada=grilla,
        cv_recall_1pct_mean=cv_recall_1pct_mean,
        cv_recall_1pct_std=cv_recall_1pct_std,
    )

    # 6. Explicabilidad (Tarea A6)
    nombres = nombres_features(X_ajuste.schema["features_raw" if es_lr else "features"])
    if es_lr:
        tabla = extraer_coeficientes_lr(modelo_clf, nombres)
        print("[INFO] Top 5 Features por Coeficiente Absoluto (LR):")
        print(tabla.head(5)[["feature", "coeficiente", "impacto"]].to_string())
    else:
        if args.model_name == "DT":
            reglas = extraer_reglas_dt(modelo_clf, nombres, max_depth=3)
            print("[INFO] Reglas principales de Decision Tree (profundidad <= 3):")
            print(reglas[:500] + "...")
        tabla = extraer_importancias(modelo_clf, nombres)
        print(f"[INFO] Top 5 Features por importancia ({args.model_name}):")
        print(tabla.head(5).to_string())
    # Tabla completa (el log solo muestra 5 filas): el orquestador la publica en S3.
    tabla.to_csv(os.path.join(args.model_dir, "explicabilidad.csv"), index=False)

    for d in (ajuste, df_final, train):
        d.unpersist()
    print("[INFO] Entrenamiento y exportacion finalizada exitosamente.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
