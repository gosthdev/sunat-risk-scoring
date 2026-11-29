"""08_inferencia: puntero ausente y lógica de score/rank con un PipelineModel mínimo."""

import importlib

import pytest

pytest.importorskip("pyspark")
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

try:
    inf = importlib.import_module("08_inferencia")
except ImportError:  # s3_paths aún sin las constantes de inferencia
    inf = None


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("test-inferencia")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield s
    s.stop()


pytestmark = pytest.mark.skipif(inf is None, reason="08_inferencia no importable")


def test_sin_puntero_devuelve_none(spark, tmp_path):
    assert inf.leer_puntero(spark, str(tmp_path / "actual.json")) is None


def test_lee_puntero(spark, tmp_path):
    (tmp_path / "actual.json").write_text(
        '{"run_id": "r1", "model_uri": "m", "dataset_version": "v"}'
    )
    assert inf.leer_puntero(spark, str(tmp_path / "actual.json"))["run_id"] == "r1"


def test_score_y_rank_por_mes(spark):
    train = spark.createDataFrame(
        [(0.0, 0), (1.0, 0), (9.0, 1), (10.0, 1)], ["x", "label"]
    )
    modelo = Pipeline(
        stages=[
            VectorAssembler(inputCols=["x"], outputCol="features"),
            LogisticRegression(),
        ]
    ).fit(train)
    # b y c empatan en x: el desempate es ruc asc; a es de otro mes.
    entradas = spark.createDataFrame(
        [
            ("c", 9.0, 0, "L", "2026-04"),
            ("b", 9.0, 1, "L", "2026-04"),
            ("d", 0.0, 0, "L", "2026-04"),
            ("a", 0.0, 0, "L", "2026-05"),
        ],
        ["ruc", "x", "ya_ssco", "departamento", "mes_referencia"],
    )
    filas = inf.puntuar(modelo, entradas, "r1").collect()
    assert list(inf.puntuar(modelo, entradas, "r1").columns) == inf.COLUMNAS
    por_ruc = {r.ruc: r for r in filas}
    assert [por_ruc[k].rank for k in "bcd"] == [1, 2, 3]
    assert por_ruc["a"].rank == 1
    assert 0.5 < por_ruc["b"].score <= 1.0 and por_ruc["d"].score < 0.5
    assert {r.run_id for r in filas} == {"r1"}


def test_main_sin_inference_inputs_no_escribe(spark, tmp_path, monkeypatch):
    (tmp_path / "actual.json").write_text(
        '{"run_id": "r1", "model_uri": "m", "dataset_version": "v"}'
    )
    monkeypatch.setattr(inf, "GOLD_MODEL_ARTIFACTS", str(tmp_path))
    monkeypatch.setattr(inf, "GOLD_INFERENCE_INPUTS", str(tmp_path / "no_existe"))
    monkeypatch.setattr(inf, "GOLD_INFERENCIAS", str(tmp_path / "out"))
    monkeypatch.setattr(inf, "create_spark_session", lambda _n: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)
    assert inf.main() == 0
    assert not (tmp_path / "_staging").exists() and not (tmp_path / "out").exists()
