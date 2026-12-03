-- Vista para QuickSight: recorrido de cada mes del Padrón por las capas del pipeline
-- (bronze -> silver -> gold -> población elegible -> predicciones). Una fila por mes y etapa.
-- uso: Entrenamiento para los cortes de VERSION_CORTES (src/spark/common/dataset_versions.py),
--   Datos nuevos para los meses posteriores al último corte (los que solo se puntúan), Historial el resto.
-- es_ultimo_mes = 1 para el mes más reciente del Padrón (valor por defecto del control de mes).
-- Fuente: sunat_ssco.silver_quality_report, gold_ruc_features,
--   gold_inference_inputs, gold_inferencias
CREATE OR REPLACE VIEW sunat_ssco.dash_recorrido AS
WITH calidad AS (
    SELECT
        format('%d%02d', CAST(anio AS INTEGER), CAST(mes AS INTEGER)) AS mes_referencia,
        filas_bronze,
        filas_cuarentena_bronze,
        filas_silver
    FROM sunat_ssco.silver_quality_report
    WHERE fuente = 'padron_ruc'
),
gold AS (
    SELECT CAST(mes_referencia AS VARCHAR) AS mes_referencia, COUNT(*) AS filas
    FROM sunat_ssco.gold_ruc_features
    GROUP BY 1
),
elegibles AS (
    SELECT CAST(mes_referencia AS VARCHAR) AS mes_referencia, COUNT(*) AS filas
    FROM sunat_ssco.gold_inference_inputs
    GROUP BY 1
),
predicciones AS (
    SELECT CAST(mes_referencia AS VARCHAR) AS mes_referencia, COUNT(*) AS filas
    FROM sunat_ssco.gold_inferencias
    GROUP BY 1
),
etapas AS (
    SELECT c.mes_referencia, 1 AS orden_etapa, '1. Bronze (carga cruda)' AS etapa,
           c.filas_bronze AS filas, c.filas_cuarentena_bronze AS filas_rechazadas
    FROM calidad c
    UNION ALL
    SELECT mes_referencia, 2, '2. Silver (limpio)', filas_silver, NULL FROM calidad
    UNION ALL
    SELECT mes_referencia, 3, '3. Gold (features por RUC)', filas, NULL FROM gold
    UNION ALL
    SELECT mes_referencia, 4, '4. Población elegible', filas, NULL FROM elegibles
    UNION ALL
    SELECT mes_referencia, 5, '5. Predicciones del modelo', filas, NULL FROM predicciones
)
SELECT
    e.mes_referencia,
    CASE
        WHEN e.mes_referencia IN ('202506', '202512', '202603') THEN 'Entrenamiento'
        WHEN e.mes_referencia > '202603' THEN 'Datos nuevos (inferencia)'
        ELSE 'Historial'
    END                                                                  AS uso,
    e.orden_etapa,
    e.etapa,
    e.filas,
    e.filas_rechazadas,
    CASE WHEN e.mes_referencia = MAX(e.mes_referencia) OVER () THEN 1 ELSE 0 END AS es_ultimo_mes
FROM etapas e
