"""Pruebas de contratos del pipeline: C2, C3, C5, preprocesamiento y métricas."""

import json
import re

import numpy as np

from src.models.evaluation.metrics import (
    _bootstrap_pr_auc_ci,
    _serializar_ndjson,
)
from src.models.export_outputs import _resolver_git_commit
from src.models.launch_manual import SAGEMAKER_METRIC_DEFINITIONS


def test_regex_c5_fold_unico():
    regex = next(
        m["Regex"]
        for m in SAGEMAKER_METRIC_DEFINITIONS
        if m["Name"] == "cv_pr_auc_fold"
    )
    log = "[METRIC] cv_pr_auc_fold=0.3410\n[METRIC] cv_pr_auc_fold=0.3490"
    assert re.findall(regex, log) == ["0.3410", "0.3490"]
    assert len(SAGEMAKER_METRIC_DEFINITIONS) == 8


def test_git_commit_real_o_unknown(monkeypatch):
    monkeypatch.setenv("GIT_COMMIT", "abc123")
    assert _resolver_git_commit() == "abc123"
    monkeypatch.delenv("GIT_COMMIT")
    assert _resolver_git_commit() != "HEAD"


def test_ndjson_metricas_sin_nan_y_una_linea():
    line = _serializar_ndjson({"a": float("nan"), "b": 1.5, "c": float("inf")})
    assert line.count("\n") == 1 and line.endswith("\n")
    assert json.loads(line) == {"a": None, "b": 1.5, "c": None}


def test_bootstrap_descarta_remuestreos_sin_positivos():
    y = np.array([1] + [0] * 99)
    s = np.linspace(1, 0, 100)
    low, high = _bootstrap_pr_auc_ci(y, s, n_bootstrap=200, seed=1)
    # Con un solo positivo, contar los remuestreos vacíos como 0.0 arrastraba el IC a 0.
    assert low > 0.0 and high >= low


def test_lanzador_rechaza_buckets_de_perf():
    import pytest

    from src.models.launch_manual import lanzar_training_job_manual

    with pytest.raises(ValueError, match="rendimiento"):
        lanzar_training_job_manual(
            run_id="r", model_name="LR", gold_bucket="sunat-risk-scoring-perf-x10"
        )
