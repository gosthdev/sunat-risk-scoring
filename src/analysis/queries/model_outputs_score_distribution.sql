-- Distribución de scores por clase (label 0 vs label 1) del modelo oficial.
-- Histograma de 20 bins entre 0 y 1; útil para detectar separación y calibración.
--
-- run_id del modelo campeón: ssco-run-<id>-<modelo>-<variante>-<w1|w0>-<run_tag>, como lo arma
-- construir_run_id del orquestador (sale en el leaderboard). Ejemplo: campeón del tag 43676508857.

SELECT
    label,
    FLOOR(score * 20) / 20.0        AS bin_inicio,
    FLOOR(score * 20) / 20.0 + 0.05 AS bin_fin,
    COUNT(*)                         AS n_ruc,
    ROUND(AVG(score), 4)             AS score_promedio
FROM predictions
WHERE
    run_id    = 'ssco-run-E17-cb-v2-w0-43676508857'
    AND split = 'test'
GROUP BY
    label,
    FLOOR(score * 20)
ORDER BY
    label ASC,
    bin_inicio ASC;