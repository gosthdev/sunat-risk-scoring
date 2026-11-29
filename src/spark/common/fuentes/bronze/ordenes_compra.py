"""Bronze de Órdenes de Compra: CSV crudo -> Parquet tipado por (anio, mes)."""

from bronze_io import escribir_bronze, leer_raw, separar_esquema
from s3_paths import (
    BRONZE_ORDENES_COMPRA,
    BRONZE_ORDENES_COMPRA_QUARANTINE,
    RAW_ORDENES_COMPRA,
)
from schema_definitions import ORDENES_COMPRA_SCHEMA


def bronze(spark, periodos):
    clean_df, cuarentena = separar_esquema(
        leer_raw(spark, RAW_ORDENES_COMPRA, ORDENES_COMPRA_SCHEMA, periodos)
    )
    escribir_bronze(
        spark,
        "ordenes_compra",
        clean_df,
        cuarentena,
        BRONZE_ORDENES_COMPRA,
        BRONZE_ORDENES_COMPRA_QUARANTINE,
        periodos,
    )
