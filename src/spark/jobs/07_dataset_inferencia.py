"""
EMR Step 7 — Insumos de inferencia (gold/inference_inputs) para los meses del Padrón
posteriores al último corte de entrenamiento.

Misma población y exclusión de PRICOS que 06_dataset_curado, pero sin label, split ni
folds: se puntúan todos los RUC elegibles, y `ya_ssco` marca los que ya tienen una
resolución SSCO emitida al corte del mes (no se descartan). El target encoding usa las
tasas del train de la versión del modelo (MODELO_DATASET_VERSION, por defecto v3).

Uso: spark-submit --py-files common.zip 07_dataset_inferencia.py
"""

import os
import sys

from curado import (
    claves_target_encoding,
    codificar_fuera_de_fold,
    filtrar_poblacion,
)
from dataset_versions import cortes_inferencia, fecha_de_version
from pyspark.sql.functions import (
    coalesce,
    col,
    format_string,
    lit,
    when,
)
from pyspark.sql.functions import (
    min as spark_min,
)
from s3_paths import (
    GOLD_INFERENCE_INPUTS,
    GOLD_MODEL_INPUTS,
    GOLD_RUC_FEATURES,
    SILVER_PRICOS,
    SILVER_SSCO,
    staging_de,
)
from spark_session_factory import create_spark_session

# Columnas de train que necesita el target encoding (ver claves_target_encoding).
COLS_TRAIN_TE = ["ruc", "ciiu_principal", "departamento", "ruc_correlativo"]


def _norm(c):
    return format_string("%011d", col(c).cast("long"))


def construir_inferencia(features_df, ssco_df, pricos_df, train_df, version):
    """Filas de inferencia: meses > último corte de entrenamiento, sin PRICOS, con ya_ssco.

    `train_df`: filas train de model_inputs (ruc, ciiu_principal, departamento,
    ruc_correlativo, fold, label) de la versión del modelo. Devuelve None si no hay
    meses de inferencia.
    """
    feats = features_df.withColumn(
        "mes_referencia", col("mes_referencia").cast("string")
    )
    meses = [r[0] for r in feats.select("mes_referencia").distinct().collect()]
    cortes = cortes_inferencia(meses)
    if not cortes:
        return None
    cortes_df = features_df.sparkSession.createDataFrame(
        cortes, "mes_referencia string, _fecha_corte string"
    )

    pricos = pricos_df.select(_norm("RUC").alias("_ruc_prico")).distinct()
    ssco_col = "RUC" if "RUC" in ssco_df.columns else "ruc"
    # Primera emisión por RUC: si es <= corte del mes, el RUC ya era SSCO a esa fecha.
    ssco = ssco_df.groupBy(_norm(ssco_col).alias("_ruc_ssco")).agg(
        spark_min(col("fecha_emision").cast("date")).alias("_emision")
    )

    inf = (
        filtrar_poblacion(feats.join(cortes_df, on="mes_referencia"))
        .withColumn("_ruc", _norm("RUC"))
        .join(pricos, col("_ruc") == col("_ruc_prico"), "left_anti")
        .join(ssco, col("_ruc") == col("_ruc_ssco"), "left")
        .withColumn(
            "ya_ssco",
            coalesce(
                when(col("_emision") <= col("_fecha_corte").cast("date"), 1), lit(0)
            ).cast("int"),
        )
        # drop("RUC") también borraría "ruc" (Spark ignora mayúsculas): se renombra después.
        .drop("RUC", "es_prico", "_ruc_prico", "_ruc_ssco", "_emision", "_fecha_corte")
        .withColumnRenamed("_ruc", "ruc")
    )

    # Target encoding: inferencia entra como fold -1 (ve todo el train) y no aporta a
    # las tasas porque solo el split 'train' las calcula.
    train = train_df.select(*COLS_TRAIN_TE, "fold", "label").withColumn(
        "split", lit("train")
    )
    dataset = train.unionByName(
        inf.select(*COLS_TRAIN_TE, "mes_referencia")
        .withColumn("fold", lit(-1))
        .withColumn("label", lit(None).cast("int"))
        .withColumn("split", lit("inferencia")),
        allowMissingColumns=True,
    )
    nombres_te = []
    for nombre, _, clave in claves_target_encoding():
        dataset = codificar_fuera_de_fold(dataset, clave, nombre)
        nombres_te.append(nombre)
    te = dataset.filter(col("split") == "inferencia").select(
        "ruc", "mes_referencia", *nombres_te
    )
    return inf.join(te, on=["ruc", "mes_referencia"]).withColumn(
        "dataset_version_te", lit(version)
    )


def existe(spark, uri):
    """Existencia explícita vía Hadoop FS (local, s3, etc.); cualquier otro error se propaga."""
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def main():
    version = os.environ.get("MODELO_DATASET_VERSION", "v3")
    fecha_de_version(version)  # valida la versión

    spark = create_spark_session("07_dataset_inferencia")
    try:
        features = spark.read.parquet(GOLD_RUC_FEATURES)
        # Sin meses de inferencia se sale antes de tocar model_inputs (solo existe tras el job 06).
        meses = [
            str(r[0]) for r in features.select("mes_referencia").distinct().collect()
        ]
        if not cortes_inferencia(meses):
            print("[07_dataset_inferencia] Sin meses de inferencia: no se escribe nada")
            return 0
        train = None
        if existe(spark, GOLD_MODEL_INPUTS):
            train = spark.read.parquet(GOLD_MODEL_INPUTS).filter(
                (col("dataset_version") == version) & (col("split") == "train")
            )
        if train is None or train.isEmpty():
            raise RuntimeError(
                f"model_inputs sin train para la versión {version}: "
                "corre el job 06 de esa versión antes de la inferencia"
            )
        salida = construir_inferencia(
            features,
            spark.read.parquet(SILVER_SSCO),
            spark.read.parquet(SILVER_PRICOS),
            train,
            version,
        )
        if salida is None:
            print("[07_dataset_inferencia] Sin meses de inferencia: no se escribe nada")
            return 0
        (
            salida.write.mode("overwrite")
            .partitionBy("mes_referencia")
            .parquet(staging_de(GOLD_INFERENCE_INPUTS))
        )
        escrito = spark.read.parquet(staging_de(GOLD_INFERENCE_INPUTS))
        print(
            f"[07_dataset_inferencia] SALIDA gold_inference_inputs: "
            f"filas={escrito.count()} version_te={version}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
