-- Vista para QuickSight: top 1000 RUC por score de riesgo SSCO, por corrida y split, con features.
-- rank_en_split reemplaza a rank_global (que mezcla train y test).
-- OJO: split='train' tiene scores inflados (el modelo se ajustó ahí); filtrar split='test' por defecto.
-- antiguedad_contratacion_estado_dias es un proxy (primera orden de compra), no la antigüedad real del RUC.
-- experimento: id extraído del run_id (p.ej. 'E5'); run_tag: sufijo numérico del run_id (la tanda de entrenamiento).
-- es_ultima_corrida = 1 si la corrida pertenece al run_tag más reciente de su dataset_version.
-- es_campeon = 1 para el campeón V2 de su run_tag (recall@1% de CV, luego AP de CV, luego LR).
-- Fuente: sunat_ssco.predictions, model_runs, gold_ruc_features
CREATE OR REPLACE VIEW sunat_ssco.dash_ranking AS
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
mapa_version AS (
    SELECT * FROM (VALUES
        ('v1', '202506'),
        ('v2', '202512'),
        ('v3', '202603')
    ) AS t (dataset_version, mes_referencia)
),
ranked AS (
    SELECT
        run_id,
        split,
        ruc,
        score,
        label,
        departamento,
        contrata_con_estado,
        ROW_NUMBER() OVER (
            PARTITION BY run_id, split
            ORDER BY score DESC, ruc ASC
        ) AS rank_en_split,
        COUNT(*) OVER (
            PARTITION BY run_id, split
        ) AS n_en_split
    FROM sunat_ssco.predictions
)
SELECT
    k.run_id,
    r.model_name,
    r.variant,
    r.dataset_version,
    r.experimento,
    r.run_tag,
    r.es_ultima_corrida,
    r.es_campeon,
    r.cv_recall_1pct_mean,
    r.cv_pr_auc_mean,
    k.split,
    k.ruc,
    k.score,
    k.label,
    k.rank_en_split,
    k.rank_en_split * 1.0 / k.n_en_split        AS percentil_rank,
    k.departamento,
    k.contrata_con_estado,
    f.tipo_contribuyente,
    f.ciiu_principal,
    f.nro_trabajadores,
    f.n_ordenes,
    f.monto_total_soles,
    f.n_entidades_distintas,
    f.es_prico,
    f.see_afiliado,
    f.antiguedad_contratacion_estado_dias,
    f.see_antiguedad_dias,
    f.see_n_tipos,
    f.cambio_estado,
    f.cambio_tipo_facturacion,
    f.meses_hueco,
    f.nuevo_en_periodo,
    f.meses_en_padron
FROM ranked k
JOIN runs r
    ON r.run_id = k.run_id
JOIN mapa_version m
    ON m.dataset_version = r.dataset_version
LEFT JOIN sunat_ssco.gold_ruc_features f
    ON CAST(f.mes_referencia AS VARCHAR) = m.mes_referencia
    AND CAST(f.ruc AS VARCHAR) = CAST(k.ruc AS VARCHAR)
WHERE k.rank_en_split <= 1000
