"""
EMR Step 7 — Insumos de inferencia (gold/inference_inputs) para los meses del Padrón
posteriores al último corte de entrenamiento.

Misma población y exclusión de PRICOS que 06_dataset_curado, pero sin label, split ni
folds: se puntúan todos los RUC elegibles, y `ya_ssco` marca los que ya tienen una
resolución SSCO emitida al corte del mes (no se descartan). El target encoding lo aplica
el PipelineModel del job 08 con las tasas que guardó al entrenar.

Uso: spark-submit --py-files common.zip 07_dataset_inferencia.py
"""

import sys

from curado import filtrar_poblacion
from dataset_versions import cortes_inferencia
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
    GOLD_RUC_FEATURES,
    SILVER_PRICOS,
    SILVER_SSCO,
    staging_de,
)
from spark_session_factory import create_spark_session


def _norm(c):
    return format_string("%011d", col(c).cast("long"))


def construir_inferencia(features_df, ssco_df, pricos_df):
    """Filas de inferencia: meses > último corte de entrenamiento, sin PRICOS, con ya_ssco.

    Devuelve None si no hay meses de inferencia.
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

    return inf


def main():
    spark = create_spark_session("07_dataset_inferencia")
    try:
        features = spark.read.parquet(GOLD_RUC_FEATURES)
        meses = [
            str(r[0]) for r in features.select("mes_referencia").distinct().collect()
        ]
        if not cortes_inferencia(meses):
            print("[07_dataset_inferencia] Sin meses de inferencia: no se escribe nada")
            return 0
        salida = construir_inferencia(
            features,
            spark.read.parquet(SILVER_SSCO),
            spark.read.parquet(SILVER_PRICOS),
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
            f"filas={escrito.count()}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
