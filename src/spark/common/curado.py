"""Piezas del curado compartidas por 06_dataset_curado y 07_dataset_inferencia.

Viven en common/ porque en EMR solo common.zip viaja con el job: un job no puede
importar a otro.
"""

from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    concat,
    lit,
    substring,
)
from pyspark.sql.functions import (
    count as spark_count,
)
from pyspark.sql.functions import (
    sum as spark_sum,
)
from pyspark.sql.window import Window

# Peso de la prevalencia en el target encoding: una categoría necesita ~100 RUC para
# alejarse de ella (con ~700 positivos en train casi todas tienen 0 o 1).
M_SUAVIZADO = 100
# Población elegible: tipos de contribuyente con algún SSCO en el registro, ACTIVO y
# afiliado al SEE. En v3 deja ~2,1 M de 13 M RUC y conserva el 100 % de los SSCO; el
# resto son negativos triviales (sobre todo personas naturales sin negocio).
TIPOS_ELEGIBLES = (
    "EMPRESA INDIVIDUAL DE RESPONSABILIDAD LIMITADA",
    "PERSONA NATURAL CON NEGOCIO",
    "SOCIEDAD ANONIMA CERRADA",
    "SOCIEDAD COMERCIAL DE RESPONSABILIDAD LIMITADA",
    "CONTRATOS COLABORACION EMPRESARIAL",
    "SOCIEDAD POR ACCIONES CERRADA SIMPLIFICADA",
    "SOCIEDAD IRREGULAR",
    "SOCIEDAD ANONIMA",
)


def filtrar_poblacion(padron_features_df):
    """Deja solo los RUC que pueden ser SSCO: tipo elegible, ACTIVO y afiliado al SEE."""
    faltan = {"tipo_contribuyente", "Estado", "see_afiliado"} - set(
        padron_features_df.columns
    )
    if faltan:
        raise ValueError(f"ruc_features sin columnas para filtrar población: {faltan}")
    return padron_features_df.filter(
        col("tipo_contribuyente").isin(*TIPOS_ELEGIBLES)
        & (col("Estado") == "ACTIVO")
        & (col("see_afiliado") == 1)
    )


def claves_target_encoding():
    """(nombre, columnas que necesita, expresión de la categoría) de cada target encoding.

    Medido en v3 (categorías marcadas con train, evaluadas en test): CIIU lift ~6,
    CIIU x departamento ~7, cohorte de RUC ~3. La cohorte separa el prefijo (10/20...)
    porque cada prefijo numera sus RUC por separado.
    """
    return [
        ("te_ciiu", ["ciiu_principal"], col("ciiu_principal")),
        (
            "te_ciiu_depto",
            ["ciiu_principal", "departamento"],
            concat(col("ciiu_principal"), lit("|"), col("departamento")),
        ),
        (
            "te_cohorte_ruc",
            ["ruc", "ruc_correlativo"],
            concat(
                substring(col("ruc"), 1, 2),
                lit("|"),
                (col("ruc_correlativo") / 100000).cast("long").cast("string"),
            ),
        ),
    ]


def codificar_fuera_de_fold(dataset_df, clave, nombre, m=M_SUAVIZADO):
    """Agrega `nombre` = tasa suavizada de SSCO de la categoría `clave`, sin fuga.

    Train en el fold k: tasa con el train de los otros folds. Test: con todo train.
    Suavizado m-estimate hacia la prevalencia de train; categoría nula o sin datos
    toma la prevalencia, así la columna nunca es nula.
    """
    train = dataset_df.filter(col("split") == "train")
    prev = train.agg(avg(col("label").cast("double"))).first()[0] or 0.0

    por_fold = train.groupBy(clave.alias("_k"), "fold").agg(
        spark_count("*").alias("_n_f"), spark_sum("label").alias("_p_f")
    )
    w_k = Window.partitionBy("_k")
    por_fold = por_fold.withColumn("_n_t", spark_sum("_n_f").over(w_k)).withColumn(
        "_p_t", spark_sum("_p_f").over(w_k)
    )
    # Train ve los otros folds; test (fold -1) ve todo train.
    tabla = por_fold.select(
        "_k",
        "fold",
        (col("_n_t") - col("_n_f")).alias("_n"),
        (col("_p_t") - col("_p_f")).alias("_p"),
    ).unionByName(
        por_fold.select(
            "_k",
            lit(-1).cast("int").alias("fold"),
            col("_n_t").alias("_n"),
            col("_p_t").alias("_p"),
        ).dropDuplicates(["_k"])
    )

    return (
        dataset_df.withColumn("_k", clave)
        .join(tabla, on=["_k", "fold"], how="left")
        .withColumn(
            nombre,
            (
                (coalesce(col("_p"), lit(0)) + lit(m * prev))
                / (coalesce(col("_n"), lit(0)) + lit(m))
            ).cast("double"),
        )
        .drop("_k", "_n", "_p")
    )
