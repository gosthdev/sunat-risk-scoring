-- Vista para QuickSight: inferencia por periodo (score y rank de cada RUC en cada mes_referencia), con features.
-- Sin límite de rank: QuickSight filtra el top N. Para el top 1% usar percentil_rank <= 0.01.
-- es_ultimo_mes = 1 para el mes_referencia más reciente (valor por defecto del control de mes).
-- es_senal = 1 si el RUC está en el top 1% del mes (percentil_rank <= 0.01): es la decisión "candidato SSCO". El score solo es una
--   probabilidad y la tasa base es ~0.05%, así que un umbral fijo (p. ej. 0.5) no marcaría a nadie.
-- lift = score / score promedio del mes: cuántas veces supera al RUC típico (confianza relativa).
-- ya_ssco = 1 si el RUC ya estaba en la lista SSCO al corte de ese mes (ocultarlo para ver solo candidatos nuevos).
-- Une gold_ruc_features por el mismo mes_referencia (sin mapa_version), así los meses nuevos entran solos.
-- antiguedad_contratacion_estado_dias es un proxy (primera orden de compra), no la antigüedad real del RUC.
-- Fuente: sunat_ssco.gold_inferencias, model_runs, gold_ruc_features
CREATE OR REPLACE VIEW sunat_ssco.dash_inferencia AS
WITH inf AS (
    SELECT
        CAST(mes_referencia AS VARCHAR)                                  AS mes_referencia,
        run_id,
        CAST(ruc AS VARCHAR)                                             AS ruc,
        score,
        rank,
        ya_ssco,
        departamento,
        COUNT(*) OVER (PARTITION BY mes_referencia, run_id)              AS n_en_mes,
        AVG(score) OVER (PARTITION BY mes_referencia, run_id)            AS score_medio,
        MAX(CAST(mes_referencia AS VARCHAR)) OVER ()                     AS ultimo_mes
    FROM sunat_ssco.gold_inferencias
)
SELECT
    i.mes_referencia,
    i.run_id,
    r.model_name,
    r.variant,
    r.dataset_version,
    i.ruc,
    i.score,
    i.rank,
    i.rank * 1.0 / i.n_en_mes                                            AS percentil_rank,
    i.score / NULLIF(i.score_medio, 0)                                   AS lift,
    CASE WHEN i.rank * 1.0 / i.n_en_mes <= 0.01 THEN 1 ELSE 0 END        AS es_senal,
    i.ya_ssco,
    i.departamento,
    CASE WHEN i.mes_referencia = i.ultimo_mes THEN 1 ELSE 0 END          AS es_ultimo_mes,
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
FROM inf i
LEFT JOIN sunat_ssco.model_runs r
    ON r.run_id = i.run_id
LEFT JOIN sunat_ssco.gold_ruc_features f
    ON CAST(f.mes_referencia AS VARCHAR) = i.mes_referencia
    AND CAST(f.ruc AS VARCHAR) = i.ruc
