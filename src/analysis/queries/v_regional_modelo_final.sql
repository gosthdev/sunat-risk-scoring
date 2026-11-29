-- Panorama regional del panel con el campeón de la última tanda (split test).
-- Fuente: sunat_ssco.dash_regional
CREATE OR REPLACE VIEW sunat_ssco.v_regional_modelo_final AS
SELECT
    departamento,
    ruc_activos,
    pct_informalidad,
    recaudacion_soles,
    concentracion_pricos,
    pct_pricos_sobre_activos,
    n_ruc_scoreados,
    n_ssco_reales,
    n_en_top_1pct,
    pct_top_1pct_del_depto,
    score_promedio,
    (1E3 * n_ssco_reales) / NULLIF(n_ruc_scoreados, 0) AS ssco_por_mil
FROM sunat_ssco.dash_regional
WHERE es_campeon = 1
    AND es_ultima_corrida = 1
    AND split = 'test'
    AND dataset_version = (SELECT MAX(dataset_version) FROM sunat_ssco.dash_corridas)
