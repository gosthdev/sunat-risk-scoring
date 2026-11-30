-- Vista base: cada corrida de model_runs con su tanda y banderas. Las vistas v_* del panel la usan en vez de fijar un run_id.
-- run_tag: sufijo numérico del run_id (la tanda de entrenamiento).
-- es_ultima_corrida = 1 si la corrida pertenece al run_tag más reciente de su dataset_version.
-- es_campeon = 1 para el campeón V2 de su run_tag (recall@1% de CV, luego AP de CV, luego LR).
-- es_version_vigente = 1 para la dataset_version más reciente (v3 > v2 > v1).
-- Fuente: sunat_ssco.model_runs
CREATE OR REPLACE VIEW sunat_ssco.dash_corridas AS
WITH base AS (
    SELECT
        run_id,
        model_name,
        variant,
        usa_pesos,
        dataset_version,
        fecha,
        segundos_entrenamiento,
        REGEXP_EXTRACT(run_id, '^ssco-run-([^-]+)-', 1)   AS experimento,
        REGEXP_EXTRACT(run_id, '-([0-9]+)$', 1)           AS run_tag,
        metricas_cv.cv_recall_1pct_mean                   AS cv_recall_1pct_mean,
        metricas_cv.cv_pr_auc_mean                        AS cv_pr_auc_mean
    FROM sunat_ssco.model_runs
)
SELECT
    b.*,
    CASE
        WHEN b.run_tag = FIRST_VALUE(b.run_tag) OVER (
            PARTITION BY b.dataset_version
            ORDER BY b.fecha DESC, b.run_tag DESC
        ) THEN 1
        ELSE 0
    END AS es_ultima_corrida,
    CASE
        WHEN b.variant = 'V2' AND ROW_NUMBER() OVER (
            PARTITION BY b.dataset_version, b.run_tag, b.variant
            ORDER BY
                b.cv_recall_1pct_mean DESC NULLS LAST,
                b.cv_pr_auc_mean DESC NULLS LAST,
                CASE WHEN b.model_name = 'LR' THEN 0 ELSE 1 END
        ) = 1 THEN 1
        ELSE 0
    END AS es_campeon,
    CASE WHEN b.dataset_version = MAX(b.dataset_version) OVER () THEN 1 ELSE 0 END AS es_version_vigente
FROM base b
