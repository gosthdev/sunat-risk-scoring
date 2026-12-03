-- Tabla de los explicabilidad.csv que deja cada entrenamiento (gold/model_explainability/run_id=.../).
-- Árboles: feature,importancia. LR: feature,coeficiente,impacto,abs_coef. Por eso columnas genéricas en texto;
-- dash_explicabilidad las normaliza. El crawler de gold excluye esta carpeta: las particiones las suma
-- model_explainability_particiones.sql.
-- shortcut: bucket fijo (el SQL no recibe GOLD_BUCKET); parametrizar si el gold cambia de nombre.
CREATE EXTERNAL TABLE IF NOT EXISTS sunat_ssco.model_explainability (
    feature  string,
    valor    string,
    impacto  string,
    abs_coef string
)
PARTITIONED BY (run_id string)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
LOCATION 's3://sunat-risk-scoring-gold/model_explainability/'
TBLPROPERTIES ('skip.header.line.count' = '1')
