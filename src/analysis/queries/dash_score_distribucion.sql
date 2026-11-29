-- Vista para QuickSight: distribución de scores por corrida, split y label (20 bins de 0.05).
-- OJO: split='train' tiene scores inflados (el modelo se ajustó ahí); filtrar split='test' por defecto.
-- pr_auc y roc_auc son métricas de test: solo se pegan a las filas split='test' (NULL en train).
-- experimento: id extraído del run_id (p.ej. 'E5'); run_tag: sufijo numérico del run_id (la tanda de entrenamiento).
-- es_ultima_corrida = 1 si la corrida pertenece al run_tag más reciente de su dataset_version.
-- es_campeon = 1 para el campeón V2 de su run_tag (recall@1% de CV, luego AP de CV, luego LR).
-- Fuente: sunat_ssco.predictions, model_runs, model_metrics
CREATE OR REPLACE VIEW sunat_ssco.dash_score_distribucion AS
WITH base AS (
    -- shortcut: los CTE base/runs se repiten en las 3 vistas dash_*; extraer a una vista común si se añade otra.
    SELECT
        run_id,
        model_name,
        variant,
        dataset_version,
        fecha,
        REGEXP_EXTRACT(run_id, '^ssco-run-([^-]+)-', 1)   AS experimento,
        REGEXP_EXTRACT(run_id, '-([0-9]+)$', 1)           AS run_tag,
        metricas_cv.cv_recall_1pct_mean                   AS cv_recall_1pct_mean,
        metricas_cv.cv_pr_auc_mean                        AS cv_pr_auc_mean
    FROM sunat_ssco.model_runs
),
runs AS (
    SELECT
        b.*,
        CASE
            WHEN b.run_tag = FIRST_VALUE(b.run_tag) OVER (
                PARTITION BY b.dataset_version
                ORDER BY b.fecha DESC, b.run_tag DESC
            ) THEN 1
            ELSE 0
        END AS es_ultima_corrida,
        -- Misma regla que seleccionar_modelo_campeon: recall@1% de CV, luego AP de CV, luego LR.
        CASE
            WHEN b.variant = 'V2' AND ROW_NUMBER() OVER (
                PARTITION BY b.dataset_version, b.run_tag, b.variant
                ORDER BY
                    b.cv_recall_1pct_mean DESC NULLS LAST,
                    b.cv_pr_auc_mean DESC NULLS LAST,
                    CASE WHEN b.model_name = 'LR' THEN 0 ELSE 1 END
            ) = 1 THEN 1
            ELSE 0
        END AS es_campeon
    FROM base b
),
bins AS (
    SELECT
        p.run_id,
        p.split,
        p.label,
        LEAST(CAST(FLOOR(p.score * 20) AS INTEGER), 19) AS bin_idx,
        COUNT(*)                                        AS n_ruc,
        AVG(p.score)                                    AS score_promedio
    FROM sunat_ssco.predictions p
    GROUP BY
        p.run_id,
        p.split,
        p.label,
        LEAST(CAST(FLOOR(p.score * 20) AS INTEGER), 19)
)
SELECT
    b.run_id,
    r.model_name,
    r.variant,
    r.dataset_version,
    r.experimento,
    r.run_tag,
    r.es_ultima_corrida,
    r.es_campeon,
    r.cv_recall_1pct_mean,
    r.cv_pr_auc_mean,
    b.split,
    b.label,
    b.bin_idx,
    b.bin_idx / 20.0                                    AS bin_inicio,
    (b.bin_idx + 1) / 20.0                              AS bin_fin,
    b.n_ruc,
    ROUND(b.score_promedio, 4)                          AS score_promedio,
    b.n_ruc * 1.0 / SUM(b.n_ruc) OVER (
        PARTITION BY b.run_id, b.split, b.label
    )                                                   AS pct_en_bin,
    m.pr_auc,
    m.roc_auc
FROM bins b
JOIN runs r
    ON r.run_id = b.run_id
LEFT JOIN sunat_ssco.model_metrics m
    ON m.run_id = b.run_id
    AND b.split = 'test'
