-- Vista para QuickSight: qué variables pesan más en cada modelo de Spark, con nombres legibles.
-- Cada variable original junta sus columnas transformadas (__cap, __imp, __nulo, __ohe_N): su importancia es la suma.
-- importancia: la del árbol (RF/GBT/DT) o |coeficiente| (LR); peso_relativo la lleva a % dentro del modelo.
-- direccion: solo LR dice si sube o baja el riesgo (la de la columna con mayor |coeficiente|); en árboles queda NULL.
-- Fuente: sunat_ssco.model_explainability, v_modelos
CREATE OR REPLACE VIEW sunat_ssco.dash_explicabilidad AS
WITH base AS (
    SELECT
        run_id,
        regexp_replace(feature, '__(cap|imp|nulo|ohe_.*)$', '') AS variable,
        COALESCE(TRY_CAST(NULLIF(abs_coef, '') AS DOUBLE), TRY_CAST(valor AS DOUBLE)) AS importancia,
        NULLIF(impacto, '') AS impacto
    FROM sunat_ssco.model_explainability
),
por_variable AS (
    SELECT
        run_id,
        variable,
        SUM(importancia)                      AS importancia,
        MAX_BY(impacto, importancia)          AS direccion
    FROM base
    GROUP BY run_id, variable
)
SELECT
    v.run_id,
    m.nombre,
    m.tanda,
    m.es_campeon,
    m.es_ultima_corrida,
    v.variable,
    CASE v.variable
        WHEN 'te_ciiu'                             THEN 'Riesgo histórico del rubro (CIIU)'
        WHEN 'te_ciiu_depto'                       THEN 'Riesgo histórico rubro × departamento'
        WHEN 'te_cohorte_ruc'                      THEN 'Riesgo histórico de la cohorte de RUC'
        WHEN 'tipo_facturacion'                    THEN 'Tipo de facturación'
        WHEN 'tipo_contabilidad'                   THEN 'Tipo de contabilidad'
        WHEN 'tipo_contribuyente'                  THEN 'Tipo de contribuyente'
        WHEN 'ciiu_principal'                      THEN 'Actividad económica (CIIU)'
        WHEN 'actividad_economica_principal'       THEN 'Actividad económica principal'
        WHEN 'departamento'                        THEN 'Departamento'
        WHEN 'informalidad_epen_departamento'      THEN 'Informalidad laboral del departamento'
        WHEN 'meses_en_padron'                     THEN 'Meses en el Padrón'
        WHEN 'meses_hueco'                         THEN 'Meses fuera del Padrón'
        WHEN 'nuevo_en_periodo'                    THEN 'Nuevo en el periodo'
        WHEN 'cambio_estado'                       THEN 'Cambió de estado'
        WHEN 'cambio_tipo_facturacion'             THEN 'Cambió de tipo de facturación'
        WHEN 'see_afiliado'                        THEN 'Afiliado al SEE'
        WHEN 'see_antiguedad_dias'                 THEN 'Antigüedad en el SEE'
        WHEN 'see_n_tipos'                         THEN 'Tipos de comprobante en el SEE'
        WHEN 'see_factura_portal'                  THEN 'Emite facturas en el portal SEE'
        WHEN 'see_boleta_portal'                   THEN 'Emite boletas en el portal SEE'
        WHEN 'see_sistema_propio'                  THEN 'Emite desde sistema propio (SEE)'
        WHEN 'see_solo_honorarios'                 THEN 'Solo recibos por honorarios'
        WHEN 'n_ordenes'                           THEN 'Órdenes de compra del Estado'
        WHEN 'monto_total_soles'                   THEN 'Monto total contratado con el Estado'
        WHEN 'monto_maximo_soles'                  THEN 'Monto máximo de una orden'
        WHEN 'monto_mediano_soles'                 THEN 'Monto mediano de las órdenes'
        WHEN 'monto_por_trabajador'                THEN 'Monto contratado por trabajador'
        WHEN 'n_entidades_distintas'               THEN 'Entidades públicas distintas'
        WHEN 'pct_monto_en_entidad_principal'      THEN '% del monto en la entidad principal'
        WHEN 'pct_ordenes_anuladas'                THEN '% de órdenes anuladas'
        WHEN 'antiguedad_contratacion_estado_dias' THEN 'Antigüedad como proveedor del Estado'
        WHEN 'nro_trabajadores'                    THEN 'Número de trabajadores'
        WHEN 'sin_trabajadores'                    THEN 'Sin trabajadores declarados'
        WHEN 'nrotrab_disponible'                  THEN 'Dato de trabajadores disponible'
        WHEN 'ruc_prefijo'                         THEN 'Tipo de RUC (prefijo)'
        WHEN 'ruc_correlativo'                     THEN 'Antigüedad del RUC (correlativo)'
        ELSE v.variable
    END AS variable_legible,
    v.importancia,
    v.importancia / SUM(v.importancia) OVER (PARTITION BY v.run_id) AS peso_relativo,
    RANK() OVER (PARTITION BY v.run_id ORDER BY v.importancia DESC) AS puesto,
    v.direccion
FROM por_variable v
JOIN sunat_ssco.v_modelos m
    ON m.run_id = v.run_id
