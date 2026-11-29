"""Pruebas del entrenamiento con Spark MLlib (train.py).

Valida:
- Entrenamiento completo de LR, DT, RF y GBT con sus artefactos (C2, C3, modelo, explicabilidad).
- Regex de métricas del Contrato C5 y JSON de una línea (C3).
- Target encoding sin fuga del fold de validación.
- Submuestreo, pesos balanceados, tope de categorías y winsor.
- Descarte de features 100% nulas y elección de la mejor combinación.
"""

import json
import os
import re
import shutil
import tempfile

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("pyspark", reason="pyspark es necesario para entrenar")
if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
    pytest.importorskip("jdk4py", reason="se necesita Java para Spark")

from src.models.export_outputs import _guardar_single_line_json
from src.models.launch_manual import SAGEMAKER_METRIC_DEFINITIONS
from src.models.train import (
    agregar_pesos,
    agregar_target_encoding,
    construir_preprocesamiento,
    crear_sesion_spark,
    indice_mejor,
    seleccionar_columnas,
    submuestrear,
)
from src.models.train import main as train_main
from tests._dataset_minimo import escribir_parquet_minimo

GRILLAS_RAPIDAS = {
    "LR": {"regParam": [1e-3, 1e-4]},
    "DT": {"maxDepth": [3, 4], "minInstancesPerNode": [5]},
    "RF": {"numTrees": [10], "maxDepth": [4], "minInstancesPerNode": [5]},
    "GBT": {
        "maxIter": [10],
        "stepSize": [0.1],
        "maxDepth": [3],
        "minInstancesPerNode": [5],
    },
}


@pytest.fixture(scope="module")
def spark():
    return crear_sesion_spark()


def _entrenar(tmp_dir, modelo, pesos="si", neg_ratio=0):
    datos = os.path.join(tmp_dir, "data")
    escribir_parquet_minimo(datos, n_rows=500)
    salida = os.path.join(tmp_dir, "out")
    model_dir = os.path.join(tmp_dir, "model")
    args = [
        "--train_dir", datos,
        "--model_dir", model_dir,
        "--output_dir", salida,
        "--run_id", f"ssco-run-test-{modelo.lower()}",
        "--model_name", modelo,
        "--usa_pesos", pesos,
        "--neg_ratio", str(neg_ratio),
        "--param_grid_json", json.dumps(GRILLAS_RAPIDAS[modelo]),
        "--ruta_salida_predicciones", os.path.join(salida, "preds.parquet"),
        "--ruta_salida_run_record", os.path.join(salida, "rr.json"),
    ]  # fmt: skip
    assert train_main(args) == 0
    return salida, model_dir


@pytest.mark.parametrize("modelo", ["LR", "DT", "RF", "GBT"])
def test_entrenamiento_completo_deja_todos_los_artefactos(spark, modelo, capsys):
    with tempfile.TemporaryDirectory() as tmp:
        salida, model_dir = _entrenar(tmp, modelo, neg_ratio=2)
        log = capsys.readouterr().out
        assert "[METRIC] cv_recall_1pct_mean=" in log
        assert len(re.findall(r"\[METRIC\] cv_pr_auc_fold=", log)) == 5

        with open(os.path.join(salida, "rr.json"), encoding="utf-8") as f:
            lineas = f.readlines()
        assert len(lineas) == 1
        record = json.loads(lineas[0])
        assert record["model_name"] == modelo
        assert record["usa_pesos"] is True
        assert "version_spark" in record
        assert {"cv_pr_auc_mean", "cv_recall_1pct_mean"} <= set(record["metricas_cv"])
        assert record["hiperparametros_ganadores"]

        preds = pd.read_parquet(os.path.join(salida, "preds.parquet"))
        assert len(preds) == 500
        assert preds["rank_global"].tolist() == list(range(1, 501))
        assert preds["score"].is_monotonic_decreasing
        assert preds["score"].between(0, 1).all()

        assert os.path.isfile(os.path.join(model_dir, "model.tar.gz"))
        assert os.path.isdir(os.path.join(model_dir, "spark_model"))
        tabla = pd.read_csv(os.path.join(model_dir, "explicabilidad.csv"))
        assert "feature" in tabla.columns
        assert not tabla["feature"].str.match(r"^f\d+$").all()


def test_modelo_guardado_puntua_datos_nuevos_sin_label(spark):
    """load + transform sobre filas sin label/split/fold ni te_* da los scores de test."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F

    from src.models.target_encoding import TargetEncoderModel

    with tempfile.TemporaryDirectory() as tmp:
        salida, model_dir = _entrenar(tmp, "LR")
        modelo = PipelineModel.load(os.path.join(model_dir, "spark_model"))
        assert isinstance(modelo.stages[0], TargetEncoderModel)

        datos = spark.read.parquet(os.path.join(tmp, "data"))
        nuevos = datos.filter(F.col("split") == "test").drop(
            "label", "split", "fold", *[c for c in datos.columns if c.startswith("te_")]
        )
        puntuados = modelo.transform(nuevos).select(
            F.col("ruc").cast("string").alias("ruc"),
            vector_to_array("probability")[1].alias("score"),
        )
        nuevo = puntuados.toPandas().set_index("ruc")["score"]

        preds = pd.read_parquet(os.path.join(salida, "preds.parquet"))
        esperado = preds[preds["split"] == "test"].set_index(
            preds[preds["split"] == "test"]["ruc"].astype(str)
        )["score"]
        assert len(nuevo) == len(esperado) > 0
        np.testing.assert_allclose(
            nuevo.loc[esperado.index].to_numpy(), esperado.to_numpy(), atol=1e-9
        )


def test_target_encoder_categoria_nueva_recibe_la_prevalencia(spark):
    from src.models.target_encoding import TargetEncoderMEstimate

    df = spark.createDataFrame(
        [("A", "lima", "20100000001", 1, 1.0)] * 2
        + [("A", "lima", "20100000002", 1, 0.0)] * 2
        + [("B", "cusco", "10400000003", 2, 0.0)] * 4,
        "ciiu_principal string, departamento string, ruc string,"
        " ruc_correlativo long, label double",
    )
    te = TargetEncoderMEstimate(m=2).fit(df)
    nuevo = spark.createDataFrame(
        [("A", "lima", "20100000009", 1), ("Z", "puno", "20100000010", 1)],
        "ciiu_principal string, departamento string, ruc string, ruc_correlativo long",
    )
    filas = {r["ciiu_principal"]: r for r in te.transform(nuevo).collect()}
    # A: (2 positivos + 2·0,25) / (4 filas + 2); prevalencia = 2/8.
    assert filas["A"]["te_ciiu"] == pytest.approx(2.5 / 6)
    assert filas["Z"]["te_ciiu"] == pytest.approx(0.25)  # no vista: prevalencia
    assert filas["Z"]["te_ciiu_depto"] == pytest.approx(0.25)


def test_regex_metricas_c5():
    """Cada regex del Contrato C5 hace match con la línea de log que imprime train.py."""
    regex = {m["Name"]: m["Regex"] for m in SAGEMAKER_METRIC_DEFINITIONS}
    for linea, nombre, valor in [
        ("[METRIC] cv_pr_auc_mean=0.3452", "cv_pr_auc_mean", "0.3452"),
        ("[METRIC] cv_recall_1pct_mean=0.5300", "cv_recall_1pct_mean", "0.5300"),
        ("[METRIC] cv_pr_auc_fold=0.3410", "cv_pr_auc_fold", "0.3410"),
        ("[METRIC] train_pr_auc=0.3821", "train_pr_auc", "0.3821"),
        ("[METRIC] n_train=118400", "n_train", "118400"),
        ("[METRIC] n_pos_train=592", "n_pos_train", "592"),
        ("[METRIC] n_features_transformadas=68", "n_features_transformadas", "68"),
        ("[METRIC] train_seconds=14.50", "train_seconds", "14.50"),
    ]:
        assert re.search(regex[nombre], linea).group(1) == valor


def test_run_record_en_una_sola_linea():
    with tempfile.TemporaryDirectory() as tmp:
        ruta = os.path.join(tmp, "rr.json")
        _guardar_single_line_json({"run_id": "r", "m": {"a": 0.4}}, ruta)
        with open(ruta, encoding="utf-8") as f:
            assert len(f.readlines()) == 1


def _df_te(spark, label_fold0):
    filas = []
    for i in range(60):
        fold = i % 3
        label = label_fold0 if fold == 0 else int(i % 4 == 0)
        filas.append(
            (f"2010000{i:04d}", "train", fold, float(label), "4659", "LIMA", 1000.0 + i)
        )
    return spark.createDataFrame(
        filas,
        "ruc string, split string, fold int, label double, ciiu_principal string, "
        "departamento string, ruc_correlativo double",
    )


def test_target_encoding_de_una_ronda_no_ve_el_fold_de_validacion(spark):
    """Cambiar las etiquetas del fold validado no cambia las tasas del resto."""
    from pyspark.sql import functions as F

    def tasas(label_fold0):
        df = _df_te(spark, label_fold0)
        fold_te = F.when(F.col("fold") != 0, F.col("fold")).otherwise(F.lit(-1))
        out, _ = agregar_target_encoding(df, fold_te)
        return {r["ruc"]: r["te_ciiu"] for r in out.filter("fold != 0").collect()}

    assert tasas(0) == tasas(1)


def test_target_encoding_train_fuera_de_fold_y_validacion_con_todo(spark):
    from pyspark.sql import functions as F

    df = _df_te(spark, 1)
    fold_te = F.when(F.col("fold") != 0, F.col("fold")).otherwise(F.lit(-1))
    out, tablas = agregar_target_encoding(df, fold_te, m=0)
    pdf = out.toPandas()
    # Con m=0 la tasa de una fila de train es la de los otros folds de train.
    tasa_fold2 = pdf.loc[pdf["fold"] == 2, "label"].mean()
    assert pdf.loc[pdf["fold"] == 1, "te_ciiu"].iloc[0] == pytest.approx(tasa_fold2)
    # La validación (fold 0) usa los folds 1 y 2 completos.
    tasa_12 = pdf.loc[pdf["fold"] != 0, "label"].mean()
    assert pdf.loc[pdf["fold"] == 0, "te_ciiu"].iloc[0] == pytest.approx(tasa_12)
    assert tablas["prevalencia"] == pytest.approx(tasa_12)


def test_submuestreo_conserva_todos_los_positivos(spark):
    df = spark.createDataFrame(
        [(float(i % 50 == 0),) for i in range(5000)], "label double"
    )
    muestra = submuestrear(df, neg_ratio=3, seed=7)
    assert muestra.filter("label = 1").count() == 100
    assert 150 < muestra.filter("label = 0").count() < 450


def test_pesos_balanceados_igualan_el_peso_de_cada_clase(spark):
    df = spark.createDataFrame([(float(i < 10),) for i in range(100)], "label double")
    pdf = agregar_pesos(df).toPandas()
    por_clase = pdf.groupby("label")["peso"].sum()
    assert por_clase[0.0] == pytest.approx(50.0)
    assert por_clase[1.0] == pytest.approx(50.0)


def _tamanos_ohe(campo):
    attrs = campo.metadata["ml_attr"]["attrs"]
    nombres = [a["name"] for g in attrs.values() for a in g]
    return {
        c: sum(n.startswith(f"{c}__ohe") for n in nombres)
        for c in ("departamento", "ciiu_principal")
    }


def test_tope_de_categorias_y_categoria_desconocida(spark):
    n = 400
    df = spark.createDataFrame(
        [(f"D{i % 40}", f"C{i % 60}", float(i % 2)) for i in range(n)],
        "departamento string, ciiu_principal string, label double",
    )
    modelo = construir_preprocesamiento(
        df, [], ["departamento", "ciiu_principal"], [], es_lr=True
    ).fit(df)
    tam = _tamanos_ohe(modelo.transform(df).schema["features_raw"])
    assert tam["departamento"] <= 25
    assert tam["ciiu_principal"] <= 30
    # Una categoría nunca vista cae en la de infrecuentes, sin error.
    nuevo = spark.createDataFrame(
        [("NUEVO", "OTRO", 0.0)],
        "departamento string, ciiu_principal string, label double",
    )
    assert modelo.transform(nuevo).count() == 1


def test_arboles_reciben_categorias_nativas_sin_one_hot(spark):
    df = spark.createDataFrame(
        [(f"D{i % 40}", float(i % 7), float(i), float(i % 2)) for i in range(400)],
        "departamento string, pocos double, muchos double, label double",
    )
    modelo = construir_preprocesamiento(
        df, ["pocos", "muchos"], ["departamento"], [], es_lr=False
    ).fit(df)
    campo = modelo.transform(df).schema["features"]
    assert campo.metadata["ml_attr"]["num_attrs"] == 3  # sin one-hot: una por variable
    nominales = {
        a["name"] for a in campo.metadata["ml_attr"]["attrs"].get("nominal", [])
    }
    assert {"departamento__cap", "pocos__imp"} <= nominales
    assert "muchos__imp" not in nominales


def test_pesos_moderados_dan_al_positivo_la_raiz_del_desbalance(spark):
    df = spark.createDataFrame([(float(i < 4),) for i in range(404)], "label double")
    pdf = agregar_pesos(df, moderado=True).toPandas()
    assert set(pdf.loc[pdf["label"] == 0, "peso"]) == {1.0}
    assert pdf.loc[pdf["label"] == 1, "peso"].iloc[0] == pytest.approx(10.0)


def test_winsor_no_aplasta_columnas_casi_todo_cero(spark):
    """Con el p99.5 en cero no se recorta: los pocos valores altos sobreviven."""
    from pyspark.ml.functions import vector_to_array

    valores = [0.0] * 998 + [5e6, 9e6]
    df = spark.createDataFrame(
        [(v, float(i % 3), float(i % 2)) for i, v in enumerate(valores)],
        "monto_total_soles double, pct_ordenes_anuladas double, label double",
    )
    cols = ["monto_total_soles", "pct_ordenes_anuladas"]
    modelo = construir_preprocesamiento(df, cols, [], [], es_lr=True).fit(df)
    out = modelo.transform(df).select(vector_to_array("features_raw").alias("v"))
    montos = np.array([r["v"][0] for r in out.collect()])
    assert montos.max() == pytest.approx(np.log1p(9e6))


def test_seleccionar_columnas_excluye_features_vacias(spark, capsys):
    df = spark.createDataFrame(
        [(1.0, None, "LIMA"), (2.0, None, None)],
        "monto_total_soles double, nro_trabajadores double, departamento string",
    )
    num, cat = seleccionar_columnas(df, "V2")
    assert num == ["monto_total_soles"]
    assert cat == ["departamento"]
    assert "nro_trabajadores llega 100% nula" in capsys.readouterr().out


def test_indice_mejor_prioriza_recall_y_desempata_por_ap():
    cv_res = {
        "mean_test_recall_1pct": np.array([0.50, 0.60, 0.60, 0.40]),
        "mean_test_ap": np.array([0.90, 0.10, 0.20, 0.95]),
    }
    assert indice_mejor(cv_res) == 2
