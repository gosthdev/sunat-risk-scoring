-- Vista para QuickSight: resumen regional (EPEN, PRICOS, recaudación) + riesgo del modelo por departamento, corrida y split.
-- Las columnas regionales (ruc_activos, pct_informalidad, recaudacion_soles, concentracion_pricos) vienen de un
-- snapshot único (gold_regional_summary) y se repiten por run_id/split: en QuickSight usar MAX/AVG, no SUM.
-- OJO: split='train' tiene scores inflados (el modelo se ajustó ahí); filtrar split='test' por defecto.
-- Departamentos sin predicciones salen con run_id NULL.
-- experimento: id extraído del run_id (p.ej. 'E5'); run_tag: sufijo numérico del run_id (la tanda de entrenamiento).
-- es_ultima_corrida = 1 si la corrida pertenece al run_tag más reciente de su dataset_version.
-- es_campeon = 1 para el campeón V2 de su run_tag (recall@1% de CV, luego AP de CV, luego LR).
-- Fuente: sunat_ssco.gold_regional_summary, predictions, model_runs
CREATE OR REPLACE VIEW sunat_ssco.dash_regional AS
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
ranked AS (
    SELECT
        run_id,
        split,
        UPPER(TRIM(departamento)) AS departamento,
        score,
        label,
        ROW_NUMBER() OVER (
            PARTITION BY run_id, split
            ORDER BY score DESC, ruc ASC
        ) AS rank_en_split,
        COUNT(*) OVER (
            PARTITION BY run_id, split
        ) AS n_en_split
    FROM sunat_ssco.predictions
),
modelo AS (
    SELECT
        run_id,
        split,
        departamento,
        COUNT(*)                                                             AS n_ruc_scoreados,
        SUM(label)                                                           AS n_ssco_reales,
        AVG(score)                                                           AS score_promedio,
        SUM(CASE WHEN rank_en_split <= n_en_split * 0.01 THEN 1 ELSE 0 END)  AS n_en_top_1pct
    FROM ranked
    GROUP BY run_id, split, departamento
)
SELECT
    g.departamento,
    g.ruc_activos,
    g.pct_informalidad,
    g.recaudacion_soles,
    g.concentracion_pricos,
    ROUND(g.concentracion_pricos * 100.0 / NULLIF(g.ruc_activos, 0), 4)  AS pct_pricos_sobre_activos,
    md.run_id,
    r.model_name,
    r.variant,
    r.dataset_version,
    r.experimento,
    r.run_tag,
    r.es_ultima_corrida,
    r.es_campeon,
    r.cv_recall_1pct_mean,
    r.cv_pr_auc_mean,
    md.split,
    md.n_ruc_scoreados,
    md.n_ssco_reales,
    ROUND(md.score_promedio, 4)                                          AS score_promedio,
    md.n_en_top_1pct,
    md.n_en_top_1pct * 1.0 / NULLIF(md.n_ruc_scoreados, 0)               AS pct_top_1pct_del_depto
FROM sunat_ssco.gold_regional_summary g
LEFT JOIN modelo md
    ON UPPER(TRIM(g.departamento)) = md.departamento
LEFT JOIN runs r
    ON r.run_id = md.run_id
