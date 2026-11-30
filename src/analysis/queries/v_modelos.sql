-- Comparación de modelos del panel: métricas de test de las corridas de la última tanda de la versión vigente.
-- es_campeon = 1 marca al modelo elegido (hoja "Calidad del experimento elegido").
-- Fuente: sunat_ssco.model_metrics, dash_corridas
CREATE OR REPLACE VIEW sunat_ssco.v_modelos AS
SELECT
    r.experimento,
    r.model_name AS modelo,
    r.variant,
    r.usa_pesos,
    m.run_id,
    r.segundos_entrenamiento,
    m.n AS n_prueba,
    m.n_positivos,
    m.prevalencia,
    m.pr_auc,
    m.pr_auc_ic_bajo,
    m.pr_auc_ic_alto,
    m.roc_auc,
    m.recall_at_1pct,
    m.recall_at_5pct,
    m.precision_at_1pct,
    m.lift_at_1pct,
    m.recall_lima,
    m.recall_resto,
    r.es_campeon
FROM sunat_ssco.model_metrics m
JOIN sunat_ssco.dash_corridas r
    ON r.run_id = m.run_id
WHERE r.es_ultima_corrida = 1
    AND r.es_version_vigente = 1
