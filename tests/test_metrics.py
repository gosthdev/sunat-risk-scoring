"""
Pruebas unitarias para la librería de métricas (B2) y baselines (B3).
"""

import json
import os
import tempfile

import numpy as np
import pandas as pd
import pytest

from src.models.evaluation.baselines import (
    baseline_analyst_rule,
    baseline_random,
    baseline_trivial,
    evaluate_and_export_baseline,
)
from src.models.evaluation.metrics import (
    compute_metrics,
    flatten_metrics,
    positivos_esperados_top_k,
)


def test_perfect_scores():
    """Scores perfectos: todos los positivos tienen mayor score que los negativos."""
    # 100 filas, 10 positivos con score 1.0, 90 negativos con score 0.0
    df = pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(100)],
            "label": [1] * 10 + [0] * 90,
            "score": [1.0] * 10 + [0.0] * 90,
            "split": ["test"] * 100,
            "departamento": ["LIMA"] * 50 + ["AREQUIPA"] * 50,
        }
    )

    metrics = compute_metrics(df, ks=[10, 20], n_bootstrap=50, seed=42)

    assert metrics["pr_auc"]["valor"] == pytest.approx(1.0, rel=1e-3)
    assert metrics["roc_auc"] == pytest.approx(1.0, rel=1e-3)
    assert metrics["precision_at_k"]["10"] == pytest.approx(1.0, rel=1e-3)
    assert metrics["recall_at_k"]["10"] == pytest.approx(1.0, rel=1e-3)
    assert metrics["lift_at_k"]["10"] == pytest.approx(10.0, rel=1e-3)
    assert metrics["metodo_pr_auc"] == "average_precision_sklearn"


def test_inverted_scores():
    """Scores completamente invertidos: positivos tienen los peores scores."""
    df = pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(100)],
            "label": [1] * 10 + [0] * 90,
            "score": [0.0] * 10 + [1.0] * 90,
            "split": ["test"] * 100,
        }
    )

    metrics = compute_metrics(df, ks=[10], n_bootstrap=10)
    assert metrics["recall_at_k"]["10"] == 0.0
    assert metrics["precision_at_k"]["10"] == 0.0
    assert metrics["pr_auc"]["valor"] < 0.15


def test_random_scores():
    """Scores aleatorios convergen a PR-AUC ≈ prevalencia y Lift@K ≈ 1."""
    np.random.seed(42)
    n = 2000
    p = 0.05
    labels = (np.random.rand(n) < p).astype(int)
    scores = np.random.rand(n)

    df = pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(n)],
            "label": labels,
            "score": scores,
            "split": ["test"] * n,
        }
    )

    metrics = compute_metrics(df, ks=[100], n_bootstrap=50, seed=42)
    prev = metrics["prevalencia"]
    assert metrics["pr_auc"]["valor"] == pytest.approx(prev, abs=0.04)
    assert metrics["lift_at_k"]["100"] == pytest.approx(1.0, abs=0.5)


def test_manual_10_rows():
    """10 filas calculadas a mano para verificar precisión exacta."""
    df = pd.DataFrame(
        {
            "ruc": [f"2000000000{i}" for i in range(10)],
            "label": [1, 0, 1, 0, 0, 0, 0, 0, 0, 0],  # 2 positivos de 10 -> prev = 0.2
            "score": [0.9, 0.8, 0.7, 0.6, 0.5, 0.4, 0.3, 0.2, 0.1, 0.0],
            "split": ["test"] * 10,
        }
    )

    metrics = compute_metrics(df, ks=[2], n_bootstrap=20, seed=42)
    # En top 2: RUC 0 (label 1), RUC 1 (label 0) -> 1 positivo en top 2
    assert metrics["precision_at_k"]["2"] == 0.5
    assert metrics["recall_at_k"]["2"] == 0.5
    assert metrics["lift_at_k"]["2"] == pytest.approx(2.5)  # 0.5 / 0.2 = 2.5


def test_bootstrap_reproducible():
    """Verifica que con la misma semilla se obtiene exactamente el mismo IC."""
    df = pd.DataFrame(
        {
            "label": [1] * 20 + [0] * 80,
            "score": np.linspace(1, 0, 100),
            "split": ["test"] * 100,
        }
    )

    m1 = compute_metrics(df, ks=[10], n_bootstrap=100, seed=999)
    m2 = compute_metrics(df, ks=[10], n_bootstrap=100, seed=999)

    assert m1["pr_auc"]["ic_bajo"] == m2["pr_auc"]["ic_bajo"]
    assert m1["pr_auc"]["ic_alto"] == m2["pr_auc"]["ic_alto"]


def test_k_exceeds_test_size():
    """K mayor al tamaño de test lanza ValueError claro."""
    df = pd.DataFrame(
        {
            "label": [1, 0, 1],
            "score": [0.9, 0.5, 0.1],
            "split": ["test"] * 3,
        }
    )

    with pytest.raises(ValueError, match="excede el tamaño"):
        compute_metrics(df, ks=[10])


def test_segment_zero_positives():
    """Un segmento con 0 positivos devuelve None (null) sin romper."""
    df = pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(20)],
            "label": [1] * 5 + [0] * 15,
            "score": np.linspace(1, 0, 20),
            "split": ["test"] * 20,
            # Todos los positivos en LIMA, TACNA tiene 0 positivos
            "departamento": ["LIMA"] * 10 + ["TACNA"] * 10,
        }
    )

    metrics = compute_metrics(df, ks=[5], n_bootstrap=20)
    assert metrics["por_segmento"]["TACNA"] is None
    assert metrics["por_segmento"]["LIMA"] is not None
    assert metrics["por_segmento"]["LIMA"]["n_positivos"] == 5


def test_all_scores_equal():
    """Todos los scores iguales no lanzan error y desempatan de forma determinística."""
    df = pd.DataFrame(
        {
            "ruc": ["20000000002", "20000000001", "20000000003"],
            "label": [0, 1, 0],
            "score": [0.5, 0.5, 0.5],
            "split": ["test"] * 3,
        }
    )

    metrics = compute_metrics(df, ks=[1], n_bootstrap=10)
    # Los 3 empatan: la plaza del top 1 se reparte, 1 positivo esperado entre 3.
    assert metrics["precision_at_k"]["1"] == pytest.approx(1 / 3)
    # La matriz de confusión sigue el orden por RUC asc: '20000000001' (label=1) primero.
    assert metrics["matriz_confusion"]["top_1pct"]["TP"] == 1


def test_rejects_train_data():
    """Rechaza datos con split == 'train' a menos que modo_diagnostico=True."""
    df = pd.DataFrame(
        {
            "label": [1, 0, 1, 0],
            "score": [0.8, 0.7, 0.3, 0.1],
            "split": ["train", "train", "test", "test"],
        }
    )

    with pytest.raises(ValueError, match="Datos de train detectados"):
        compute_metrics(df)

    # Con modo_diagnostico=True no debe fallar
    res = compute_metrics(df, ks=[1], n_bootstrap=10, modo_diagnostico=True)
    assert res is not None


def test_b0_recall_is_zero():
    """B0 Trivial asigna score 0.0 a todo."""
    df = pd.DataFrame(
        {
            "ruc": ["201", "202", "203"],
            "label": [1, 0, 0],
            "split": ["test"] * 3,
        }
    )
    b0_df = baseline_trivial(df)
    assert (b0_df["score"] == 0.0).all()
    assert b0_df["run_id"].iloc[0] == "baseline_b0_trivial"


def test_b1_three_levels():
    """B1 genera niveles distintos de score según señales heurísticas."""
    df = pd.DataFrame(
        {
            "ruc": ["201", "202", "203", "204"],
            "condicion": ["HABIDO", "NO HABIDO", "NO HALLADO", "HABIDO"],
            "nro_trab": [10, 0, 0, 5],
            "contrata_con_estado": [False, False, True, False],
            "label": [0, 1, 1, 0],
            "split": ["test"] * 4,
        }
    )
    b1_df = baseline_analyst_rule(df)
    unique_scores = b1_df["score"].nunique()
    assert unique_scores >= 3
    assert b1_df["score"].max() <= 1.0
    assert b1_df["score"].min() >= 0.0


def test_b2_random_reproducible():
    """B2 es reproducible con semilla fija y respeta contrato C2."""
    df = pd.DataFrame(
        {
            "ruc": [f"20{i}" for i in range(50)],
            "label": [1] * 5 + [0] * 45,
            "split": ["test"] * 50,
        }
    )
    b2_1 = baseline_random(df, seed=123)
    b2_2 = baseline_random(df, seed=123)
    pd.testing.assert_series_equal(b2_1["score"], b2_2["score"])


def _make_df_for_flatten(n: int = 1000, prevalence: float = 0.05) -> pd.DataFrame:
    np.random.seed(0)
    n_pos = max(1, int(n * prevalence))
    labels = [1] * n_pos + [0] * (n - n_pos)
    scores = np.linspace(1, 0, n).tolist()
    return pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(n)],
            "label": labels,
            "score": scores,
            "split": ["test"] * n,
            "departamento": ["LIMA"] * (n // 2) + ["AREQUIPA"] * (n - n // 2),
            "run_id": ["run_test"] * n,
        }
    )


# ---------------------------------------------------------------------------
# Tests de evaluate_and_export_baseline (B3 persistencia)
# ---------------------------------------------------------------------------


def _make_test_df_for_baselines(n: int = 1000) -> pd.DataFrame:
    np.random.seed(7)
    n_pos = 10
    labels = [1] * n_pos + [0] * (n - n_pos)
    scores_placeholder = np.zeros(n)
    return pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(n)],
            "label": labels,
            "score": scores_placeholder,
            "split": ["test"] * n,
            "departamento": ["LIMA"] * (n // 2) + ["AREQUIPA"] * (n - n // 2),
            "run_id": ["placeholder"] * n,
        }
    )


def test_evaluate_and_export_baseline_b0_produces_ndjson():
    """B0 produce un metrics.json de exactamente una línea con run_id correcto."""
    test_df = _make_test_df_for_baselines()

    with tempfile.TemporaryDirectory() as tmpdir:
        output_path = os.path.join(tmpdir, "metrics.json")
        flat = evaluate_and_export_baseline(
            baseline_trivial, test_df, output_path, ks=[100, 500], n_bootstrap=20
        )

        # El archivo existe y tiene exactamente una línea
        assert os.path.exists(output_path)
        with open(output_path, encoding="utf-8") as f:
            lines = f.readlines()
        assert len(lines) == 1, f"Se esperaba 1 línea, se encontraron {len(lines)}"

        # El JSON es válido y tiene el run_id del baseline
        parsed = json.loads(lines[0])
        assert parsed["run_id"] == "baseline_b0_trivial"

        # La función también devuelve el mismo dict
        assert flat["run_id"] == "baseline_b0_trivial"


def test_missing_score_raises_valueerror():
    """Contrato C2 roto: falta columna 'score' → ValueError con mensaje descriptivo."""
    df_sin_score = pd.DataFrame(
        {
            "ruc": ["20000000001", "20000000002"],
            "label": [1, 0],
            "split": ["test", "test"],
        }
    )
    with pytest.raises(ValueError, match="score"):
        compute_metrics(df_sin_score)


def test_cortes_por_contratacion_estatal():
    n = 1000
    df = pd.DataFrame(
        {
            "ruc": [f"20{i:09d}" for i in range(n)],
            "score": np.linspace(1, 0, n),
            "label": [1] * 10 + [0] * (n - 10),
            "split": "test",
            "contrata_con_estado": [1 if i % 10 == 0 else 0 for i in range(n)],
        }
    )
    m = compute_metrics(df, n_bootstrap=0)
    contr = m["por_segmento"]["CONTRATISTAS"]
    assert contr["n"] == 100
    assert contr["n_positivos"] == 1
    assert contr["advertencia_pocos_positivos"] is True
    assert m["por_segmento"]["NO_CONTRATISTAS"]["n_positivos"] == 9


def test_sin_columna_contratacion_no_hay_corte():
    df = _make_df_for_flatten()
    assert "CONTRATISTAS" not in compute_metrics(df, n_bootstrap=0)["por_segmento"]


def test_positivos_esperados_reparte_los_empates_del_corte():
    """A mano: 2 filas sobre el corte (1 positivo) y 4 empatadas (2 positivos), k=4."""
    y = np.array([1, 0, 1, 1, 0, 0, 0])
    s = np.array([0.9, 0.8, 0.5, 0.5, 0.5, 0.5, 0.1])
    # 1 + 2 positivos empatados * (4 - 2) plazas / 4 empatados = 2.0
    assert positivos_esperados_top_k(y, s, 4) == pytest.approx(2.0)
    # El orden de las filas no cambia el resultado.
    orden = np.array([6, 5, 4, 3, 2, 1, 0])
    assert positivos_esperados_top_k(y[orden], s[orden], 4) == pytest.approx(2.0)
    assert positivos_esperados_top_k(y, s, 0) == 0.0


def test_recall_de_un_arbol_no_depende_del_orden_de_las_filas():
    """Scores de hojas (muchos empates): recall@1% esperado, igual al barajar las filas."""
    rng = np.random.RandomState(0)
    n = 2000
    hoja = rng.randint(0, 5, size=n)
    label = (rng.rand(n) < 0.02 + 0.06 * (hoja == 4)).astype(int)
    df = pd.DataFrame({"label": label, "score": hoja / 4.0, "split": ["test"] * n})
    m1 = compute_metrics(df, ks=[10], n_bootstrap=0)
    m2 = compute_metrics(df.sample(frac=1, random_state=1), ks=[10], n_bootstrap=0)
    k = int(np.ceil(0.01 * n))
    esperado = positivos_esperados_top_k(label, hoja / 4.0, k) / label.sum()
    assert m1["recall_at_k"]["1pct"] == pytest.approx(esperado)
    assert m2["recall_at_k"]["1pct"] == pytest.approx(esperado)


def test_intervalo_de_recall_al_1pct():
    """El IC de recall@1% contiene el valor puntual y llega al esquema plano (C4)."""
    rng = np.random.RandomState(3)
    n = 3000
    label = (rng.rand(n) < 0.03).astype(int)
    score = (rng.rand(n) + 0.8 * label) / 1.8
    df = pd.DataFrame({"label": label, "score": score, "split": ["test"] * n})
    m = compute_metrics(df, ks=[10], n_bootstrap=200, seed=7)
    ic = m["recall_at_1pct_ic"]
    assert 0.0 <= ic["ic_bajo"] <= m["recall_at_k"]["1pct"] <= ic["ic_alto"] <= 1.0
    assert ic["ic_bajo"] < ic["ic_alto"]
    plano = flatten_metrics(m)
    assert plano["recall_at_1pct_ic_bajo"] == ic["ic_bajo"]
    assert plano["recall_at_1pct_ic_alto"] == ic["ic_alto"]
