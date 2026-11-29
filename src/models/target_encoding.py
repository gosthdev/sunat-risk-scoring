"""Target encoding (m-estimate) como Estimator/Transformer de MLlib.

El Estimator aprende, con datos etiquetados, la tasa suavizada de SSCO por categoría
de cada clave; el Transformer que devuelve la aplica a datos nuevos (sin label). Va
como primera etapa del PipelineModel guardado, así la inferencia es load + transform.

La CV no usa esta clase: allí las tasas son fuera de fold (agregar_target_encoding en
train.py). Esta es la versión "con todas las filas", la que reciben test y datos nuevos.
"""

import json
from typing import Any

from pyspark.ml import Estimator, Model
from pyspark.ml.param import Param, Params, TypeConverters
from pyspark.ml.util import DefaultParamsReadable, DefaultParamsWritable


def claves_te() -> list[tuple[str, Any]]:
    """(nombre, expresión de la categoría) de cada target encoding.

    shortcut: copia de claves_target_encoding del job 06 (src/spark/jobs/06_dataset_curado.py);
    si cambian las claves allí, cambiarlas aquí.
    """
    from pyspark.sql import functions as F

    return [
        ("te_ciiu", F.col("ciiu_principal")),
        (
            "te_ciiu_depto",
            F.concat(F.col("ciiu_principal"), F.lit("|"), F.col("departamento")),
        ),
        (
            "te_cohorte_ruc",
            F.concat(
                F.substring(F.col("ruc").cast("string"), 1, 2),
                F.lit("|"),
                (F.col("ruc_correlativo") / 100000).cast("long").cast("string"),
            ),
        ),
    ]


class _ParamsTE(Params):
    m = Param(Params._dummy(), "m", "suavizado del m-estimate", TypeConverters.toFloat)

    def __init__(self) -> None:
        super().__init__()
        self._setDefault(m=100.0)


class TargetEncoderMEstimate(Estimator, _ParamsTE):
    """fit(df con `label`) -> TargetEncoderModel con las tasas por categoría."""

    def __init__(self, m: float = 100.0) -> None:
        super().__init__()
        self._set(m=float(m))

    def _fit(self, dataset: Any) -> "TargetEncoderModel":
        from pyspark.sql import functions as F

        m = self.getOrDefault(self.m)
        prev = dataset.agg(F.avg(F.col("label").cast("double"))).first()[0] or 0.0
        tablas: dict[str, Any] = {"prevalencia": float(prev)}
        for nombre, clave in claves_te():
            filas = (
                dataset.groupBy(clave.alias("_k"))
                .agg(F.count("*").alias("n"), F.sum("label").alias("p"))
                .filter(F.col("_k").isNotNull())
                .collect()
            )
            tablas[nombre] = {r["_k"]: [int(r["n"]), float(r["p"])] for r in filas}
        return TargetEncoderModel(tablas=json.dumps(tablas), m=m)


class TargetEncoderModel(
    Model, _ParamsTE, DefaultParamsReadable, DefaultParamsWritable
):
    """Agrega te_*: (positivos + m·prevalencia) / (filas + m); nula o nueva -> prevalencia."""

    tablas = Param(
        Params._dummy(), "tablas", "tasas por categoría (JSON)", TypeConverters.toString
    )

    def __init__(self, tablas: str = "{}", m: float = 100.0) -> None:
        super().__init__()
        self._set(tablas=tablas, m=float(m))

    def _transform(self, dataset: Any) -> Any:
        from pyspark.sql import functions as F

        m = self.getOrDefault(self.m)
        tablas = json.loads(self.getOrDefault(self.tablas))
        prev = tablas["prevalencia"]
        spark = dataset.sparkSession
        for nombre, clave in claves_te():
            filas = [(k, float(n), float(p)) for k, (n, p) in tablas[nombre].items()]
            tabla = spark.createDataFrame(filas, "_k string, _n double, _p double")
            dataset = (
                dataset.withColumn("_k", clave)
                .join(F.broadcast(tabla), on="_k", how="left")
                .withColumn(
                    nombre,
                    (
                        (F.coalesce(F.col("_p"), F.lit(0.0)) + F.lit(m * prev))
                        / (F.coalesce(F.col("_n"), F.lit(0.0)) + F.lit(m))
                    ).cast("double"),
                )
                .drop("_k", "_n", "_p")
            )
        return dataset
