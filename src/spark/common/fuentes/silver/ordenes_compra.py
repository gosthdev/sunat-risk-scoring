"""Silver de Órdenes de Compra: dedupe global por orden, RUC y monto válidos."""

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    lit,
    row_number,
    trim,
    when,
    year,
)
from pyspark.sql.window import Window
from s3_paths import (
    BRONZE_ORDENES_COMPRA,
    BRONZE_ORDENES_COMPRA_QUARANTINE,
    SILVER_ORDENES_COMPRA,
    SILVER_ORDENES_COMPRA_QUARANTINE,
)
from schema_definitions import ORDENES_COMPRA_DATE_COLUMNS, VALID_YEAR_RANGE
from silver_transforms import (
    MOTIVO_COL,
    MOTIVO_FECHA_FUERA_DE_RANGO,
    MOTIVO_MONTO_NEGATIVO,
    MOTIVO_MONTO_NULO,
    MOTIVO_RUC_CONTRATISTA_INVALIDO,
    MOTIVO_RUC_ENTIDAD_INVALIDO,
    normalize_department_udf,
    procesar,
    ruc_valido,
)


def fecha_fuera_de_rango(columnas: list[str]) -> Column:
    """True si alguna fecha de la orden tiene año fuera de VALID_YEAR_RANGE.

    El crudo trae 2202 y 8202 por error de digitación. Una fecha nula no es un año
    fuera de rango (sin el coalesce, NULL no pasaría ni el filtro ni su negación).
    """
    min_year, max_year = VALID_YEAR_RANGE
    mala = lit(False)
    for fecha in ORDENES_COMPRA_DATE_COLUMNS:
        if fecha in columnas:
            mala = mala | coalesce(
                (year(col(fecha)) < min_year) | (year(col(fecha)) > max_year),
                lit(False),
            )
    return mala


def preparar_ordenes_compra(bronze: DataFrame) -> DataFrame:
    """Deduplica las órdenes por número de orden, quedándose con la última foto.

    La misma orden llega en varias cargas mensuales (≈37% de las filas de bronze).
    `dropDuplicates` elegía una versión y una partición (anio, mes) distintas en
    cada evaluación, y colapsaba en una sola todas las órdenes con `orden` nulo.
    Aquí gana la carga más reciente y las filas sin `orden` pasan sin deduplicar.
    Las filas con fecha fuera de rango no compiten: una última versión con año 2202 no
    desplaza a la versión válida anterior. Pasan sin deduplicar a `separar`, que las
    manda a cuarentena.
    """
    mala = fecha_fuera_de_rango(bronze.columns)
    fuera_de_rango = bronze.filter(mala)
    bronze = bronze.filter(~mala)
    orden_de_recencia = [col("anio").desc(), col("mes").desc()]
    if "fecha_de_emision" in bronze.columns:
        orden_de_recencia.append(col("fecha_de_emision").desc())
    ultima = Window.partitionBy("orden").orderBy(*orden_de_recencia)
    con_orden = (
        bronze.filter(col("orden").isNotNull())
        .withColumn("_rn", row_number().over(ultima))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )
    return con_orden.unionByName(bronze.filter(col("orden").isNull())).unionByName(
        fuera_de_rango
    )


def separar_ordenes_compra(entrada: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Devuelve (silver, cuarentena).

    - ruc_entidad debe ser un RUC de 11 dígitos.
    - ruc_contratista puede venir nulo, pero si viene debe ser un RUC de 11
      dígitos (el crudo mezcla RUC y DNI de 8 dígitos; un DNI no es un RUC).
    - Las fechas deben tener año en VALID_YEAR_RANGE (ver fecha_fuera_de_rango).
    - monto_total_orden_original debe existir y ser >= 0. Un monto nulo o negativo
      no se descarta en silencio: va a cuarentena con su motivo.
    """
    entidad_ok = ruc_valido(col("ruc_entidad"))
    contratista_ok = col("ruc_contratista").isNull() | ruc_valido(
        col("ruc_contratista")
    )
    monto = col("monto_total_orden_original")
    fecha_mala = fecha_fuera_de_rango(entrada.columns)
    aceptada = (
        entidad_ok & contratista_ok & coalesce(monto >= 0, lit(False)) & ~fecha_mala
    )

    motivo = concat_ws(
        ";",
        when(~entidad_ok, lit(MOTIVO_RUC_ENTIDAD_INVALIDO)),
        when(~contratista_ok, lit(MOTIVO_RUC_CONTRATISTA_INVALIDO)),
        when(monto.isNull(), lit(MOTIVO_MONTO_NULO)),
        when(monto < 0, lit(MOTIVO_MONTO_NEGATIVO)),
        when(fecha_mala, lit(MOTIVO_FECHA_FUERA_DE_RANGO)),
    )

    silver = entrada.filter(aceptada).withColumn(
        "departamento_entidad",
        normalize_department_udf(trim(col("departamento_entidad"))),
    )
    cuarentena = entrada.filter(~aceptada).withColumn(MOTIVO_COL, motivo)
    return silver, cuarentena


def silver(spark, periodos):
    # La dedupe necesita todas las versiones de cada orden: cualquier periodo
    # pendiente recalcula la tabla completa (publicacion "completa" en el registro).
    procesar(
        spark,
        "ordenes_compra",
        BRONZE_ORDENES_COMPRA,
        BRONZE_ORDENES_COMPRA_QUARANTINE,
        preparar_ordenes_compra,
        separar_ordenes_compra,
        SILVER_ORDENES_COMPRA,
        SILVER_ORDENES_COMPRA_QUARANTINE,
        None,
    )
