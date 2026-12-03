-- Vista para QuickSight: línea de tiempo de cada carga subida por el portal, etapa por etapa.
-- Cada fila es un aviso de reportar_estado.sh (gold/pipeline_eventos/, catalogado por el crawler
--   de gold como gold_pipeline_eventos): el pipeline avisa al ENTRAR a cada etapa y al final
--   (completada o error, con la etapa que falló en detalle).
-- filas / filas_rechazadas: las de esa capa para el mes del Padrón (dash_recorrido).
--   shortcut: son las del mes hoy, no las de esa carga puntual; si el mes se volvió a subir,
--   las cargas anteriores muestran los conteos de la última. Guardar filas en el evento si molesta.
-- carga: etiqueta legible para el control de QuickSight (fuente, periodo y el inicio del id).
-- Fuente: sunat_ssco.gold_pipeline_eventos, dash_recorrido
CREATE OR REPLACE VIEW sunat_ssco.dash_cargas AS
WITH ev AS (
    SELECT
        carga_id,
        fuente,
        periodo,
        estado,
        NULLIF(detalle, '')                  AS detalle,
        run_url,
        -- Hora de Lima (UTC-5, sin horario de verano): la vista no admite columnas con zona horaria.
        CAST(from_iso8601_timestamp(ts) AS TIMESTAMP) - INTERVAL '5' HOUR AS hora,
        CASE estado
            WHEN 'pendientes' THEN 1 WHEN 'rechazada' THEN 1 WHEN 'duplicada' THEN 1
            WHEN 'bronze' THEN 2 WHEN 'silver' THEN 3 WHEN 'gold' THEN 4 WHEN 'inferencia' THEN 5
            ELSE 6
        END                                  AS orden
    FROM sunat_ssco.gold_pipeline_eventos
)
SELECT
    e.fuente || ' ' || e.periodo || ' · ' || substr(e.carga_id, 1, 8) AS carga,
    e.carga_id,
    e.fuente,
    e.periodo,
    e.hora,
    e.orden,
    CASE e.estado
        WHEN 'pendientes' THEN '1. Raw: archivo recibido'
        WHEN 'rechazada'  THEN '1. Raw: rechazado'
        WHEN 'duplicada'  THEN '1. Raw: duplicado (ya se había subido)'
        WHEN 'bronze'     THEN '2. Bronze: filas escritas'
        WHEN 'silver'     THEN '3. Silver: filas limpias'
        WHEN 'gold'       THEN '4. Gold: features por RUC'
        WHEN 'inferencia' THEN '5. Inferencia: predicciones'
        WHEN 'completada' THEN '6. Completada'
        WHEN 'error'      THEN '6. Error'
        ELSE e.estado
    END                                      AS etapa,
    r.filas,
    r.filas_rechazadas,
    e.detalle,
    e.run_url
FROM ev e
LEFT JOIN sunat_ssco.dash_recorrido r
    ON e.fuente = 'padron_ruc'
    AND r.mes_referencia = replace(e.periodo, '-', '')
    AND r.orden_etapa = CASE e.estado
        WHEN 'bronze' THEN 1 WHEN 'silver' THEN 2 WHEN 'gold' THEN 3 WHEN 'inferencia' THEN 5
    END
