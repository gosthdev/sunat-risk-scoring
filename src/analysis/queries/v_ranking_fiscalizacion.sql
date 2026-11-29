-- Ranking de fiscalización del panel: campeón de la última tanda (split test) con RUC enmascarado y seudónimo.
-- Fuente: sunat_ssco.dash_ranking, dash_corridas
CREATE OR REPLACE VIEW sunat_ssco.v_ranking_fiscalizacion AS
SELECT
    run_id,
    model_name,
    variant,
    dataset_version,
    experimento,
    es_ultima_corrida,
    split,
    CONCAT(SUBSTR(ruc, 1, 2), '*******', SUBSTR(ruc, 10, 2)) AS ruc_enmascarado,
    SUBSTR(TO_HEX(SHA256(TO_UTF8(CONCAT('ssco-2026-', ruc)))), 1, 10) AS id_seudonimo,
    score,
    label,
    rank_en_split,
    percentil_rank,
    departamento,
    contrata_con_estado,
    tipo_contribuyente,
    ciiu_principal,
    nro_trabajadores,
    n_ordenes,
    monto_total_soles,
    n_entidades_distintas,
    es_prico,
    see_afiliado,
    antiguedad_contratacion_estado_dias,
    see_antiguedad_dias,
    see_n_tipos,
    cambio_estado,
    cambio_tipo_facturacion,
    meses_hueco,
    nuevo_en_periodo,
    meses_en_padron
FROM sunat_ssco.dash_ranking
WHERE es_campeon = 1
    AND es_ultima_corrida = 1
    AND split = 'test'
    AND dataset_version = (SELECT MAX(dataset_version) FROM sunat_ssco.dash_corridas)
