"""Pruebas unitarias y de integración para el orquestador de experimentos SSCO."""

import json
import os
import tempfile

import pytest

from tests._dataset_minimo import escribir_parquet_minimo

pytest.importorskip("yaml", reason="pyyaml is required for orchestrator tests")
pytest.importorskip("pandas", reason="pandas is required for orchestrator tests")
pytest.importorskip("sklearn", reason="scikit-learn is required for orchestrator tests")

from src.models.orchestrator import (
    cargar_configuracion,
    ejecutar_experimento_runner,
    filtrar_experimentos,
    generar_leaderboard_markdown,
    publicar_campeon_vigente,
    publicar_modelo_vigente,
    seleccionar_modelo_campeon,
    validar_dataset_entrada,
)
from src.models.orchestrator import (
    main as orchestrator_main,
)


def test_cargar_configuracion_valida():
    """Verifica que se pueda cargar el archivo de configuración oficial."""
    config = cargar_configuracion("config/experiments.yml")
    assert "dataset_version" in config
    assert "seed" in config
    assert "experiments" in config
    assert len(config["experiments"]) == 8

    ids = [e["id"] for e in config["experiments"]]
    assert ids == ["E1", "E2", "E3", "E4", "E5", "E6", "E7", "E8"]
    assert {e["model_name"] for e in config["experiments"]} == {"LR", "DT", "RF", "GBT"}


def test_cargar_configuracion_invalida():
    """Verifica el manejo de error ante archivos inexistentes o inválidos."""
    with pytest.raises(FileNotFoundError):
        cargar_configuracion("config/archivo_inexistente.yml")

    with tempfile.NamedTemporaryFile("w", suffix=".yml", delete=False) as f:
        f.write("clave_cualquiera: 123\n")
        temp_name = f.name

    try:
        with pytest.raises(ValueError, match="experiments"):
            cargar_configuracion(temp_name)
    finally:
        os.remove(temp_name)


def test_filtrar_experimentos():
    """Verifica el filtrado de experimentos por ID."""
    todos = [
        {"id": "E1", "model_name": "LR"},
        {"id": "E2", "model_name": "DT"},
        {"id": "E3", "model_name": "LR"},
    ]

    assert len(filtrar_experimentos(todos, "ALL")) == 3
    assert len(filtrar_experimentos(todos, "")) == 3

    filtrados_e1 = filtrar_experimentos(todos, "E1")
    assert len(filtrados_e1) == 1
    assert filtrados_e1[0]["id"] == "E1"

    filtrados_e1_e2 = filtrar_experimentos(todos, "E1, E2")
    assert len(filtrados_e1_e2) == 2

    with pytest.raises(ValueError, match="Ningún experimento coincide"):
        filtrar_experimentos(todos, "E99")


def test_validar_dataset_entrada():
    assert validar_dataset_entrada("") is not None
    assert validar_dataset_entrada("/ruta/que/no/existe") is not None
    with tempfile.TemporaryDirectory() as tmp_dir:
        assert "parquet" in validar_dataset_entrada(tmp_dir)
        escribir_parquet_minimo(tmp_dir, n_rows=50)
        assert validar_dataset_entrada(tmp_dir) is None


def test_orchestrator_falla_sin_dataset_real():
    """Sin --train_dir el modo runner debe fallar y no inventar datos."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        exit_code = orchestrator_main(
            [
                "--config",
                "config/experiments.yml",
                "--experiments",
                "E1",
                "--output_dir",
                tmp_dir,
            ]
        )
        assert exit_code == 2
        assert not os.path.exists(os.path.join(tmp_dir, "leaderboard.json"))


def test_seleccionar_modelo_campeon_regla_oficial():
    """Verifica la regla de decisión entre LR (E1) y DT (E2)."""
    # Caso 1: LR >= DT -> Campeón LR por parsimonia
    resultados_1 = [
        {
            "id": "E1",
            "model_name": "LR",
            "variant": "V2",
            "usa_pesos": "si",
            "status": "SUCCESS",
            "cv_pr_auc_mean": 0.4500,
        },
        {
            "id": "E2",
            "model_name": "DT",
            "variant": "V2",
            "usa_pesos": "si",
            "status": "SUCCESS",
            "cv_pr_auc_mean": 0.4200,
        },
    ]
    campeon_1 = seleccionar_modelo_campeon(resultados_1)
    assert campeon_1["campeon_id"] == "E1"
    assert campeon_1["campeon_model"] == "LR"
    assert campeon_1["retador_id"] == "E2"
    assert "E1" in campeon_1["justificacion"] and "E2" in campeon_1["justificacion"]

    # Caso 2: DT > LR -> Campeón DT por no-linealidad
    resultados_2 = [
        {
            "id": "E1",
            "model_name": "LR",
            "variant": "V2",
            "usa_pesos": "si",
            "status": "SUCCESS",
            "cv_pr_auc_mean": 0.4100,
        },
        {
            "id": "E2",
            "model_name": "DT",
            "variant": "V2",
            "usa_pesos": "si",
            "status": "SUCCESS",
            "cv_pr_auc_mean": 0.4800,
        },
    ]
    campeon_2 = seleccionar_modelo_campeon(resultados_2)
    assert campeon_2["campeon_id"] == "E2"
    assert campeon_2["campeon_model"] == "DT"
    assert campeon_2["retador_id"] == "E1"


def test_generar_leaderboard_markdown():
    """Verifica el formato del Leaderboard Markdown."""
    resultados = [
        {
            "id": "E1",
            "model_name": "LR",
            "variant": "V2",
            "usa_pesos": "si",
            "status": "SUCCESS",
            "cv_pr_auc_mean": 0.3500,
            "cv_pr_auc_std": 0.020,
            "train_pr_auc": 0.3600,
            "overfit_gap": 0.0100,
            "train_seconds": 1.2,
        }
    ]
    campeon_info = {
        "campeon_id": "E1",
        "campeon_model": "LR",
        "justificacion": "Mejor modelo candidato oficial.",
    }
    md = generar_leaderboard_markdown(resultados, campeon_info, "v1")
    assert "# Leaderboard Oficial" in md
    assert "| `E1` | **LR** |" in md
    assert "🏆 **CHAMPION**" in md
    assert "CV Recall@1 %" in md and "Recall@1 % (CV)" in md
    assert "Justificación de Selección de Modelo" in md


def test_orchestrator_main_end_to_end():
    """Ejecución end-to-end completa del orquestador en modo runner con un dataset mínimo de prueba."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        data_dir = os.path.join(tmp_dir, "data")
        escribir_parquet_minimo(data_dir, n_rows=600)
        summary_file = os.path.join(tmp_dir, "test_summary.md")
        cli_args = [
            "--config",
            "config/experiments.yml",
            "--experiments",
            "E1",
            "--train_dir",
            data_dir,
            "--output_dir",
            tmp_dir,
            "--output_summary_file",
            summary_file,
        ]

        exit_code = orchestrator_main(cli_args)
        assert exit_code == 0

        # Verificar existencia de archivos clave
        assert os.path.exists(summary_file)
        leaderboard_md = os.path.join(tmp_dir, "leaderboard.md")
        assert os.path.exists(leaderboard_md)
        json_leaderboard = os.path.join(tmp_dir, "leaderboard.json")
        assert os.path.exists(json_leaderboard)

        with open(json_leaderboard, "r", encoding="utf-8") as f:
            data = json.load(f)
            assert data["dataset_version"] == "v1"
            assert "campeon" in data
            assert len(data["experimentos"]) == 1
            exp0 = data["experimentos"][0]
            assert exp0["id"] == "E1"
            assert exp0["status"] == "SUCCESS"
            assert len(exp0["cv_folds"]) == 5
            assert exp0["cv_pr_auc_std"] > 0
            assert exp0["best_params"] != {}


def test_orchestrator_main_nested_summary_file():
    """Verifica que el orquestador cree directorios padres inexistentes para output_summary_file."""
    with tempfile.TemporaryDirectory() as tmp_dir:
        data_dir = os.path.join(tmp_dir, "data")
        escribir_parquet_minimo(data_dir, n_rows=600)
        nested_summary = os.path.join(tmp_dir, "nested", "deep", "custom_summary.md")
        cli_args = [
            "--config",
            "config/experiments.yml",
            "--experiments",
            "E1",
            "--train_dir",
            data_dir,
            "--output_dir",
            tmp_dir,
            "--output_summary_file",
            nested_summary,
        ]

        exit_code = orchestrator_main(cli_args)
        assert exit_code == 0
        assert os.path.exists(nested_summary)
        leaderboard_md = os.path.join(tmp_dir, "leaderboard.md")
        assert os.path.exists(leaderboard_md)


def test_orchestrator_fold_scores_and_params_fallbacks(monkeypatch):
    """Verifica la robustez en la extracción de métricas de CV y mejores parámetros ante formatos diversos."""
    import numpy as np

    with tempfile.TemporaryDirectory() as tmp_dir:
        # Mocking train_main para simular distintos run_record.json
        exp = {
            "id": "E1",
            "model_name": "LR",
            "variant": "V2",
            "usa_pesos": "si",
            "hyperparameters": {"param_grid": {"model__C": [0.1]}},
        }

        # Caso 1: Formato canónico C3 (lista y hiperparametros_ganadores)
        def mock_train_c3(args_list):
            rec_idx = args_list.index("--ruta_salida_run_record")
            rec_path = args_list[rec_idx + 1]
            os.makedirs(os.path.dirname(rec_path), exist_ok=True)
            with open(rec_path, "w", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "metricas_cv": {
                                "cv_pr_auc_mean": 0.35,
                                "cv_pr_auc_folds": [0.31, 0.33, 0.37, 0.39, 0.35],
                                "train_pr_auc": 0.40,
                            },
                            "hiperparametros_ganadores": {"model__C": 0.1},
                        }
                    )
                    + "\n"
                )
            return 0

        monkeypatch.setattr("src.models.orchestrator.train_main", mock_train_c3)
        res1 = ejecutar_experimento_runner(exp, tmp_dir, tmp_dir, 42, "v1")
        assert res1["status"] == "SUCCESS"
        assert res1["cv_folds"] == [0.31, 0.33, 0.37, 0.39, 0.35]
        assert np.isclose(
            res1["cv_pr_auc_std"], float(np.std([0.31, 0.33, 0.37, 0.39, 0.35]))
        )
        assert res1["best_params"] == {"model__C": 0.1}

        # Caso 2: Formato legado con escalares y hiperparametros_optimos
        def mock_train_legacy(args_list):
            rec_idx = args_list.index("--ruta_salida_run_record")
            rec_path = args_list[rec_idx + 1]
            with open(rec_path, "w", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "metricas_cv": {
                                "cv_pr_auc_mean": 0.28,
                                "cv_pr_auc_fold_0": 0.25,
                                "cv_pr_auc_fold_1": 0.29,
                                "cv_pr_auc_fold_2": 0.30,
                                "cv_pr_auc_fold_3": 0.26,
                                "cv_pr_auc_fold_4": 0.30,
                                "train_pr_auc": 0.32,
                            },
                            "hiperparametros_optimos": {"model__C": 1.0},
                        }
                    )
                    + "\n"
                )
            return 0

        monkeypatch.setattr("src.models.orchestrator.train_main", mock_train_legacy)
        res2 = ejecutar_experimento_runner(exp, tmp_dir, tmp_dir, 42, "v1")
        assert res2["status"] == "SUCCESS"
        assert res2["cv_folds"] == [0.25, 0.29, 0.30, 0.26, 0.30]
        assert res2["cv_pr_auc_std"] > 0
        assert res2["best_params"] == {"model__C": 1.0}

        # Caso 3: Valores nulos en JSON (cv_pr_auc_fold = null, hiperparametros_ganadores = null)
        def mock_train_nulls(args_list):
            rec_idx = args_list.index("--ruta_salida_run_record")
            rec_path = args_list[rec_idx + 1]
            with open(rec_path, "w", encoding="utf-8") as f:
                f.write(
                    json.dumps(
                        {
                            "metricas_cv": {
                                "cv_pr_auc_mean": None,
                                "cv_pr_auc_fold": None,
                                "train_pr_auc": None,
                            },
                            "hiperparametros_ganadores": None,
                        }
                    )
                    + "\n"
                )
            return 0

        monkeypatch.setattr("src.models.orchestrator.train_main", mock_train_nulls)
        res3 = ejecutar_experimento_runner(exp, tmp_dir, tmp_dir, 42, "v1")
        assert res3["status"] == "SUCCESS"
        assert res3["cv_folds"] == []
        assert res3["cv_pr_auc_std"] == 0.0
        assert res3["best_params"] == {}


def test_resultado_desde_record():
    from src.models.orchestrator import resultado_desde_record

    record = {
        "metricas_cv": {
            "cv_pr_auc_mean": 0.2,
            "train_pr_auc": 0.5,
            "cv_pr_auc_folds": [0.1, 0.2, 0.3],
        },
        "hiperparametros_ganadores": {"C": 1.0},
    }
    exp = {"id": "E1", "model_name": "LR", "variant": "V2", "usa_pesos": "si"}
    out = resultado_desde_record(exp, "run", record, 10.0, "r.json", "p.parquet")
    assert out["status"] == "SUCCESS"
    assert out["overfit_gap"] == pytest.approx(0.3)
    assert out["best_params"] == {"C": 1.0}


def test_resultado_desde_record_usa_el_tiempo_del_run_record_al_consolidar():
    from src.models.orchestrator import resultado_desde_record

    record = {
        "metricas_cv": {"cv_pr_auc_mean": 0.3, "cv_pr_auc_folds": [0.3] * 5},
        "segundos_entrenamiento": 123.4,
    }
    exp = {"id": "E1", "model_name": "LR"}
    desde_s3 = resultado_desde_record(exp, "run", record, 0.0, "r", "p")
    medido = resultado_desde_record(exp, "run", record, 9.0, "r", "p")
    assert desde_s3["train_seconds"] == 123.4
    assert medido["train_seconds"] == 9.0


def _resultado(id_, modelo, variante, pesos, auc, status="SUCCESS", recall=None):
    res = {
        "id": id_,
        "model_name": modelo,
        "variant": variante,
        "usa_pesos": pesos,
        "status": status,
        "cv_pr_auc_mean": auc,
    }
    if recall is not None:
        res["cv_recall_1pct_mean"] = recall
    return res


def test_campeon_nunca_es_un_benchmark_con_fuga():
    # El V1 (con fuga) puntúa más alto en todo, pero no es candidato. El V2 sin pesos sí lo es.
    resultados = [
        _resultado("E1", "LR", "V2", "si", 0.0, status="FAILED"),
        _resultado("E3", "LR", "V1", "si", 0.9, recall=0.9),
        _resultado("E5", "LR", "V2", "no", 0.5, recall=0.3),
        _resultado("E10", "DT", "V2", "si", 0.45, recall=0.2),
    ]
    campeon = seleccionar_modelo_campeon(resultados)
    assert campeon["campeon_id"] == "E5"
    assert campeon["retador_id"] == "E10"


def test_gbt_sin_pesos_gana_por_recall_aunque_tenga_menor_pr_auc():
    resultados = [
        _resultado("E1", "LR", "V2", "si", 0.50, recall=0.20),
        _resultado("E14", "GBT", "V2", "no", 0.40, recall=0.25),
    ]
    campeon = seleccionar_modelo_campeon(resultados)
    assert campeon["campeon_id"] == "E14"
    assert campeon["campeon_model"] == "GBT"
    assert campeon["campeon_recall_1pct"] == 0.25
    assert campeon["campeon_pr_auc"] == 0.40
    assert campeon["retador_id"] == "E1"
    assert campeon["retador_recall_1pct"] == 0.20
    for texto in ("E14", "E1 ", "0.2500", "0.2000", "0.4000", "0.5000"):
        assert texto.strip() in campeon["justificacion"]


def test_records_sin_recall_se_deciden_por_pr_auc():
    from src.models.orchestrator import resultado_desde_record

    def _fila(id_, modelo, auc, metricas_extra):
        record = {"metricas_cv": {"cv_pr_auc_mean": auc, **metricas_extra}}
        exp = {"id": id_, "model_name": modelo}
        return resultado_desde_record(exp, "run", record, 1.0, "r", "p")

    viejo = _fila("E1", "LR", 0.30, {})
    nulo = _fila(
        "E2", "DT", 0.35, {"cv_recall_1pct_mean": None, "cv_recall_1pct_std": None}
    )
    assert viejo["cv_recall_1pct_mean"] is None and viejo["cv_recall_1pct_std"] == 0.0
    assert nulo["cv_recall_1pct_mean"] is None and nulo["cv_recall_1pct_std"] == 0.0

    campeon = seleccionar_modelo_campeon([viejo, nulo])
    assert campeon["campeon_id"] == "E2"
    assert campeon["campeon_recall_1pct"] == 0.0
    generar_leaderboard_markdown([viejo, nulo], campeon, "v1")


def test_resultado_desde_record_lee_el_recall_al_1pct():
    from src.models.orchestrator import resultado_desde_record

    record = {
        "metricas_cv": {
            "cv_pr_auc_mean": 0.3,
            "cv_recall_1pct_mean": 0.21,
            "cv_recall_1pct_std": 0.02,
        }
    }
    out = resultado_desde_record(
        {"id": "E14", "model_name": "GBT"}, "run", record, 1.0, "r", "p"
    )
    assert out["cv_recall_1pct_mean"] == 0.21
    assert out["cv_recall_1pct_std"] == 0.02


def test_empate_total_gana_lr():
    resultados = [
        _resultado("E14", "GBT", "V2", "no", 0.40, recall=0.25),
        _resultado("E1", "LR", "V2", "si", 0.40, recall=0.25),
        _resultado("E2", "DT", "V2", "si", 0.40, recall=0.25),
    ]
    campeon = seleccionar_modelo_campeon(resultados)
    assert campeon["campeon_id"] == "E1"
    assert campeon["retador_id"] == "E14"


def test_un_solo_candidato_gana_sin_retador():
    campeon = seleccionar_modelo_campeon(
        [_resultado("E2", "DT", "V2", "si", 0.4, recall=0.1)]
    )
    assert campeon["campeon_id"] == "E2"
    assert campeon["retador_id"] == "N/A" and campeon["retador_model"] == "N/A"
    assert campeon["retador_pr_auc"] == 0.0 and campeon["retador_recall_1pct"] == 0.0
    assert "no hubo comparación" in campeon["justificacion"].lower()


def test_sin_candidatos_v2_no_hay_campeon():
    resultados = [
        _resultado("E3", "LR", "V1", "si", 0.9, recall=0.9),
        _resultado("E1", "LR", "V2", "si", 0.0, status="FAILED"),
    ]
    campeon = seleccionar_modelo_campeon(resultados)
    assert set(campeon) == {
        "campeon_id",
        "campeon_model",
        "campeon_pr_auc",
        "campeon_recall_1pct",
        "retador_id",
        "retador_model",
        "retador_pr_auc",
        "retador_recall_1pct",
        "justificacion",
    }
    assert campeon["campeon_id"] == "N/A" and campeon["campeon_model"] == "N/A"
    assert campeon["retador_id"] == "N/A"
    assert campeon["campeon_pr_auc"] == 0.0 and campeon["campeon_recall_1pct"] == 0.0


def test_leaderboard_ordena_por_recall_y_las_filas_cuadran_con_la_cabecera():
    resultados = [
        _resultado("E1", "LR", "V2", "si", 0.50, recall=0.20),
        _resultado("E14", "GBT", "V2", "no", 0.40, recall=0.25),
        _resultado("E3", "LR", "V1", "si", 0.90, recall=0.10),
        _resultado("E7", "RF", "V2", "si", 0.0, status="FAILED"),
        _resultado("E13", "GBT", "V2", "si", 0.0, status="DISPATCHED"),
    ]
    md = generar_leaderboard_markdown(
        resultados, seleccionar_modelo_campeon(resultados), "v1"
    )
    filas = [linea for linea in md.splitlines() if linea.startswith("|")]
    assert len({linea.count("|") for linea in filas}) == 1
    assert filas[0].index("CV Recall@1 %") < filas[0].index("CV PR-AUC")
    assert "`E14`" in filas[2] and "CHAMPION" in filas[2]
    assert "`E1`" in filas[3] and "Candidato Oficial" in filas[3]
    assert "`E3`" in filas[4] and "Benchmark Techo" in filas[4]


def test_publicar_resultado_escribe_metricas_de_test_al_final(monkeypatch, tmp_path):
    import pandas as pd

    import src.models.evaluation.metrics as met
    import src.models.orchestrator as orq

    eventos = []

    class FalsoS3:
        def upload_file(self, origen, bucket, clave):
            eventos.append(clave)

    def falso_export(df, destino, **kwargs):
        assert set(df["split"]) == {"test"}
        eventos.append(destino)

    monkeypatch.setattr(orq, "_s3_client", lambda: FalsoS3())
    monkeypatch.setattr(met, "export_metrics_flat", falso_export)

    record = tmp_path / "record.json"
    record.write_text("{}")
    preds = tmp_path / "preds.parquet"
    pd.DataFrame(
        {
            "score": [0.1, 0.9, 0.5],
            "label": [0, 1, 0],
            "split": ["train", "test", "test"],
            "run_id": ["r1"] * 3,
        }
    ).to_parquet(preds)

    orq.publicar_resultado_s3("b", "r1", str(record), str(preds), str(tmp_path))

    assert eventos[-1] == "s3://b/model_metrics/run_id=r1/metrics.json"


def test_record_viejo_con_mejor_pr_auc_no_pierde_por_no_traer_recall():
    # Corrida reanudada: E1 viene de un record sin recall. Se decide todo por PR-AUC.
    resultados = [
        _resultado("E1", "LR", "V2", "si", 0.6),
        _resultado("E13", "GBT", "V2", "no", 0.2, recall=0.4),
    ]
    campeon = seleccionar_modelo_campeon(resultados)
    assert campeon["campeon_id"] == "E1"
    assert "solo por PR-AUC" in campeon["justificacion"]


def test_publicar_modelo_vigente_sube_la_carpeta_y_apunta_actual_json(
    monkeypatch, tmp_path
):
    """El job 08 carga una carpeta: debe quedar spark_model/ sin .crc y actual.json con su URI."""
    import tarfile

    import src.models.orchestrator as orq

    origen = tmp_path / "spark_model" / "stages"
    origen.mkdir(parents=True)
    (origen / "part-0").write_text("x")
    (origen / ".part-0.crc").write_text("c")
    tar = tmp_path / "model.tar.gz"
    with tarfile.open(tar, "w:gz") as t:
        t.add(tmp_path / "spark_model", arcname="spark_model")

    class FalsoS3:
        def __init__(self):
            self.subidos: list[str] = []
            self.puesto: dict = {}

        def download_file(self, bucket, clave, destino):
            assert clave == "model_artifacts/R1/output/model.tar.gz"
            os.replace(tar, destino)

        def upload_file(self, ruta, bucket, clave):
            self.subidos.append(clave)

        def put_object(self, Bucket, Key, Body):
            self.puesto[Key] = json.loads(Body)

    s3 = FalsoS3()
    monkeypatch.setattr(orq, "_s3_client", lambda: s3)
    publicar_modelo_vigente("gold", "R1", "v3")
    assert s3.subidos == ["model_artifacts/R1/spark_model/stages/part-0"]
    assert s3.puesto["model_artifacts/actual.json"] == {
        "run_id": "R1",
        "model_uri": "s3://gold/model_artifacts/R1/spark_model/",
        "dataset_version": "v3",
    }


def _resultado_con_record(id_, run_id, recall, record_file):
    return {
        "id": id_,
        "run_id": run_id,
        "model_name": "RF",
        "variant": "V2",
        "status": "SUCCESS",
        "cv_recall_1pct_mean": recall,
        "cv_pr_auc_mean": 0.1,
        "record_file": record_file,
    }


def test_publicar_campeon_usa_el_run_id_y_la_version_del_record(monkeypatch, tmp_path):
    """Se publica el run del campeón con la dataset_version de su run_record, no la del CLI."""
    import src.models.orchestrator as orq

    record = tmp_path / "r.json"
    record.write_text(json.dumps({"dataset_version": "v3"}))
    llamadas = []
    monkeypatch.setattr(orq, "publicar_modelo_vigente", lambda *a: llamadas.append(a))
    resultados = [
        _resultado_con_record("E1", "run-E1", 0.5, str(record)),
        _resultado_con_record("E2", "run-E2", 0.6, str(record)),
    ]
    publicar_campeon_vigente("gold", resultados, "v9")
    assert llamadas == [("gold", "run-E2", "v3")]


def test_main_publica_el_modelo_solo_con_la_tanda_completa(monkeypatch, tmp_path):
    """--experiments parcial no toca actual.json; ALL sí."""
    import src.models.orchestrator as orq

    todos = cargar_configuracion("config/experiments.yml")["experiments"]
    record = tmp_path / "r.json"
    record.write_text(json.dumps({"dataset_version": "v3"}))

    def recolectar(bucket, experimentos, run_tag, output_dir):
        return [
            _resultado_con_record(e["id"], f"run-{e['id']}", 0.5, str(record))
            for e in experimentos
        ]

    publicados = []
    monkeypatch.setattr(orq, "recolectar_resultados_s3", recolectar)
    monkeypatch.setattr(orq, "publicar_leaderboard_s3", lambda *a: None)
    monkeypatch.setattr(orq, "generar_grafico_leaderboard", lambda *a: None)
    monkeypatch.setattr(
        orq, "publicar_campeon_vigente", lambda *a: publicados.append(a)
    )
    base = ["--target", "consolidar", "--output_dir", str(tmp_path)]
    orchestrator_main([*base, "--experiments", todos[0]["id"]])
    assert publicados == []
    orchestrator_main([*base, "--experiments", "ALL"])
    assert len(publicados) == 1
