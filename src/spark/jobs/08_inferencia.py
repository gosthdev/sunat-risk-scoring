"""
EMR Step 8: puntúa gold/inference_inputs con el modelo vigente.

El modelo lo señala <GOLD_MODEL_ARTIFACTS>/actual.json:
  {"run_id": ..., "model_uri": <PipelineModel de MLlib>, "dataset_version": ...}
Lo sube a mano quien entrena (ver docs/dashboard.md, "Puntero del modelo").
Sin puntero no hay modelo: avisa y termina en 0 sin escribir nada.
Salida (staging de gold/inferencias): run_id, ruc, score, rank, ya_ssco,
departamento, mes_referencia. Rank 1 = mayor score, por mes.

Uso: spark-submit --py-files common.zip 08_inferencia.py
"""

import json
import sys

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import Window
from pyspark.sql.functions import col, lit, row_number
from s3_paths import (
    GOLD_INFERENCE_INPUTS,
    GOLD_INFERENCIAS,
    GOLD_MODEL_ARTIFACTS,
    staging_de,
)
from spark_session_factory import create_spark_session

COLUMNAS = [
    "run_id",
    "ruc",
    "score",
    "rank",
    "ya_ssco",
    "departamento",
    "mes_referencia",
]


def existe(spark, uri):
    """Existencia explícita vía Hadoop FS (local, s3, etc.); cualquier otro error se propaga."""
    p = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def leer_puntero(spark, uri):
    """Devuelve el dict del puntero o None si no existe."""
    if not existe(spark, uri):
        return None
    return json.loads(spark.read.text(uri, wholetext=True).head()[0])


def puntuar(modelo, entradas, run_id):
    """score = P(clase 1); rank por mes_referencia (score desc, ruc asc)."""
    pred = modelo.transform(entradas).withColumn(
        "score", vector_to_array(col("probability"))[1]
    )
    orden = Window.partitionBy("mes_referencia").orderBy(
        col("score").desc(), col("ruc").asc()
    )
    return (
        pred.withColumn("rank", row_number().over(orden))
        .withColumn("run_id", lit(run_id))
        .select(*COLUMNAS)
    )


def main():
    spark = create_spark_session("08_inferencia")
    try:
        puntero = leer_puntero(spark, f"{GOLD_MODEL_ARTIFACTS}/actual.json")
        if puntero is None:
            print(
                "[08_inferencia] Sin modelo (actual.json no existe): no se escribe nada."
            )
            return 0

        # 07 no escribe sin meses de inferencia y el publish borra la ruta viva.
        if not existe(spark, GOLD_INFERENCE_INPUTS):
            print("[08_inferencia] Sin inference_inputs: no se escribe nada.")
            return 0
        entradas = spark.read.parquet(GOLD_INFERENCE_INPUTS)
        if entradas.isEmpty():
            print("[08_inferencia] inference_inputs sin filas: no se escribe nada.")
            return 0
        versiones = {
            r[0] for r in entradas.select("dataset_version_te").distinct().collect()
        }
        if versiones != {puntero["dataset_version"]}:
            raise RuntimeError(
                f"TE desalineado: el modelo se entrenó con dataset_version={puntero['dataset_version']} "
                f"y inference_inputs trae {sorted(versiones, key=str)}"
            )

        modelo = PipelineModel.load(puntero["model_uri"])
        salida = puntuar(modelo, entradas, puntero["run_id"])
        destino = staging_de(GOLD_INFERENCIAS)
        salida.write.mode("overwrite").partitionBy("mes_referencia").parquet(destino)
        print(
            f"[08_inferencia] SALIDA gold_inferencias: run_id={puntero['run_id']} "
            f"filas={spark.read.parquet(destino).count()}"
        )
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
