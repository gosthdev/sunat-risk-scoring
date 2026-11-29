-- Leaderboard de una tanda de entrenamiento: cruza run_records (C3) con métricas de test (C4).
-- Orden = regla de selección del orquestador (seleccionar_modelo_campeon): recall@1% de CV,
-- luego PR-AUC (AP) de CV y, en empate, LR. El campeón es la primera fila con es_candidato = 1 (V2).
-- Las métricas de test se muestran como reporte; no deciden el orden.
--
-- Uso: ejecutar en Athena workgroup 'sunat-ssco' sobre la base 'sunat_ssco'.
-- Reemplazar <run_tag> por el sufijo de la tanda (p.ej. 43676508857).

SELECT
    r.run_id,
    r.model_name,
    r.variant,
    r.dataset_version,
    r.usa_pesos,
    CASE WHEN r.variant = 'V2' THEN 1 ELSE 0 END AS es_candidato,
    r.metricas_cv.cv_recall_1pct_mean AS cv_recall_1pct_mean,
    r.metricas_cv.cv_recall_1pct_std  AS cv_recall_1pct_std,
    r.metricas_cv.cv_pr_auc_mean   AS cv_pr_auc_mean,
    r.metricas_cv.cv_pr_auc_std    AS cv_pr_auc_std,
    r.n_train,
    r.n_test,
    r.n_positivos_train,
    r.n_positivos_test,
    m.pr_auc,
    m.pr_auc_ic_bajo,
    m.pr_auc_ic_alto,
    m.roc_auc,
    m.recall_at_1pct,
    m.precision_at_1pct,
    m.lift_at_1pct,
    m.recall_at_5pct,
    m.precision_at_5pct,
    m.lift_at_5pct,
    m.recall_lima,
    m.recall_resto,
    m.brier,
    m.tp_1pct,
    m.fp_1pct,
    m.fn_1pct,
    m.tn_1pct,
    m.instancia,
    m.segundos_facturables,
    m.costo_estimado_usd,
    r.fecha
FROM model_runs r
JOIN model_metrics m
    ON r.run_id = m.run_id
WHERE r.run_id LIKE '%-<run_tag>'
ORDER BY
    es_candidato DESC,
    r.metricas_cv.cv_recall_1pct_mean DESC NULLS LAST,
    r.metricas_cv.cv_pr_auc_mean DESC NULLS LAST,
    CASE WHEN r.model_name = 'LR' THEN 0 ELSE 1 END;
