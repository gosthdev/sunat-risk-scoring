-- Comparación de modelos del panel: todas las corridas entrenadas con Spark (todas las tandas), de la versión vigente.
-- Recall siempre de validación cruzada (cv_*): el de test no se muestra. lift_cv_1pct = recall@1% de CV / 1%
--   (en el top 1%, lift = precision / prevalencia = recall / 0.01).
-- Test aporta lo que no es recall: PR-AUC con su IC, Brier, precision en el top y la matriz de confusión del top 1%.
-- brecha_sobreajuste = PR-AUC de entrenamiento - PR-AUC de CV (cuanto más alta, más memoriza).
-- es_campeon = 1 marca al elegido de cada tanda; con es_ultima_corrida = 1 es el modelo en producción.
-- Fuente: sunat_ssco.model_metrics, model_runs, dash_corridas
CREATE OR REPLACE VIEW sunat_ssco.v_modelos AS
SELECT
    c.experimento,
    c.experimento || ' ' || c.model_name || CASE WHEN c.usa_pesos THEN ' con pesos' ELSE ' sin pesos' END AS nombre,
    c.model_name AS modelo,
    c.usa_pesos,
    c.run_id,
    c.run_tag AS tanda,
    c.fecha,
    c.segundos_entrenamiento,
    r.metricas_cv.cv_recall_1pct_mean        AS recall_cv_1pct,
    r.metricas_cv.cv_recall_1pct_std         AS recall_cv_1pct_std,
    r.metricas_cv.cv_recall_1pct_mean / 0.01 AS lift_cv_1pct,
    r.metricas_cv.cv_pr_auc_mean             AS pr_auc_cv,
    r.metricas_cv.cv_pr_auc_std              AS pr_auc_cv_std,
    r.metricas_cv.train_pr_auc               AS pr_auc_train,
    r.metricas_cv.train_pr_auc - r.metricas_cv.cv_pr_auc_mean AS brecha_sobreajuste,
    m.n AS n_prueba,
    m.n_positivos,
    m.prevalencia,
    m.pr_auc            AS pr_auc_test,
    m.pr_auc_ic_bajo    AS pr_auc_test_ic_bajo,
    m.pr_auc_ic_alto    AS pr_auc_test_ic_alto,
    m.pr_auc_baseline,
    m.pr_auc / NULLIF(m.pr_auc_baseline, 0) AS pr_auc_veces_azar,
    m.brier,
    m.precision_at_100,
    m.precision_at_500,
    m.precision_at_1pct,
    m.tp_1pct,
    m.fp_1pct,
    m.fn_1pct,
    m.tn_1pct,
    c.es_campeon,
    c.es_ultima_corrida
FROM sunat_ssco.model_metrics m
JOIN sunat_ssco.model_runs r
    ON r.run_id = m.run_id
JOIN sunat_ssco.dash_corridas c
    ON c.run_id = m.run_id
WHERE m.split = 'test'
    AND r.version_spark IS NOT NULL
    AND c.es_version_vigente = 1
