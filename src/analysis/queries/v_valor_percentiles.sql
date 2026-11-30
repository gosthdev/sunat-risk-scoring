-- Valor por percentil de riesgo del campeón de la última tanda (split test): recall y monto acumulados.
-- Fuente: sunat_ssco.predictions, silver_ordenes_compra, dash_corridas
CREATE OR REPLACE VIEW sunat_ssco.v_valor_percentiles AS
WITH p AS (
    SELECT
        ruc,
        label,
        NTILE(100) OVER (ORDER BY score DESC) AS percentil_riesgo
    FROM sunat_ssco.predictions
    WHERE run_id = (
            SELECT run_id FROM sunat_ssco.dash_corridas
            WHERE es_campeon = 1 AND es_ultima_corrida = 1 AND es_version_vigente = 1
            LIMIT 1
        )
        AND split = 'test'
),
o AS (
    SELECT
        TRY_CAST(ruc_contratista AS bigint) AS ruc,
        COUNT(*) AS n_ordenes,
        SUM(monto_total_orden_original) AS monto_soles
    FROM sunat_ssco.silver_ordenes_compra
    WHERE moneda = 'Nuevos Soles' AND estadocontratacion <> 'Anulada'
    GROUP BY 1
),
agg AS (
    SELECT
        p.percentil_riesgo,
        COUNT(*) AS n_ruc,
        SUM(p.label) AS n_ssco,
        COALESCE(SUM(o.n_ordenes), 0) AS n_ordenes,
        COALESCE(SUM(o.monto_soles), 0) AS monto_soles
    FROM p
    LEFT JOIN o ON TRY_CAST(p.ruc AS bigint) = o.ruc
    GROUP BY 1
)
SELECT
    percentil_riesgo,
    percentil_riesgo / 1E2 AS fraccion_auditada,
    n_ruc,
    n_ssco,
    n_ordenes,
    monto_soles,
    SUM(n_ssco) OVER (ORDER BY percentil_riesgo ASC) AS ssco_acumulados,
    (SUM(n_ssco) OVER (ORDER BY percentil_riesgo ASC) * 1E0) / SUM(n_ssco) OVER () AS recall_acumulado,
    SUM(monto_soles) OVER (ORDER BY percentil_riesgo ASC) AS monto_acumulado
FROM agg
