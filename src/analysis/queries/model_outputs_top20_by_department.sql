-- Top-20 RUC con mayor score de riesgo SSCO, agrupados por departamento.
-- Solo evalúa el conjunto de test del modelo oficial (run_id campeón).
--
-- run_id del modelo campeón: ssco-run-<id>-<modelo>-<variante>-<w1|w0>-<run_tag>, como lo arma
-- construir_run_id del orquestador (sale en el leaderboard). Ejemplo: campeón del tag 43676508857.

SELECT
    departamento,
    ruc,
    score,
    rank_global,
    label
FROM (
    SELECT
        departamento,
        ruc,
        score,
        rank_global,
        label,
        ROW_NUMBER() OVER (
            PARTITION BY departamento
            ORDER BY score DESC
        ) AS rank_en_dept
    FROM predictions
    WHERE
        run_id     = 'ssco-run-E17-cb-v2-w0-43676508857'
        AND split  = 'test'
        AND departamento IS NOT NULL
) ranked
WHERE rank_en_dept <= 20
ORDER BY
    departamento ASC,
    score DESC;