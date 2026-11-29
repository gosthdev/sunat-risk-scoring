"""Orquestador automatizado de experimentos para modelos SSCO (Contrato C5).

Permite:
- Cargar y ejecutar la matriz oficial de experimentos (E1..E6) definida en YAML.
- Ejecutar en modo runner local (para CI/CD ultrarrápido sin costo) o despachar
  a AWS SageMaker (para corridas oficiales en producción).
- Consolidar métricas de validación cruzada (5 folds) y PR-AUC.
- Generar un Leaderboard en Markdown y JSON con selección automática del modelo
  campeón siguiendo la regla de decisión metodológica del proyecto.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tarfile
import tempfile
import time
from typing import Any

import numpy as np
import yaml

# Imports de modelos
try:
    from src.models.launch_manual import lanzar_orquestador_sagemaker
    from src.models.train import main as train_main
except ImportError:
    from launch_manual import (  # type: ignore[import-not-found,no-redef]
        lanzar_orquestador_sagemaker,
    )
    from train import main as train_main  # type: ignore[import-not-found,no-redef]


def cargar_configuracion(config_path: str) -> dict[str, Any]:
    """Carga y valida el archivo de configuración YAML de experimentos."""
    if not os.path.isfile(config_path):
        raise FileNotFoundError(
            f"Archivo de configuración no encontrado: {config_path}"
        )

    with open(config_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)

    if not isinstance(config, dict) or "experiments" not in config:
        raise ValueError("El archivo YAML debe contener la clave raíz 'experiments'.")

    return config


def filtrar_experimentos(
    experimentos: list[dict[str, Any]], filtro: str
) -> list[dict[str, Any]]:
    """Filtra los experimentos según la lista especificada (e.g. 'ALL' o 'E1,E2')."""
    if not filtro or filtro.strip().upper() == "ALL":
        return experimentos

    ids_permitidos = {x.strip().upper() for x in filtro.split(",") if x.strip()}
    seleccionados = [
        e for e in experimentos if str(e.get("id", "")).upper() in ids_permitidos
    ]

    if not seleccionados:
        raise ValueError(
            f"Ningún experimento coincide con el filtro '{filtro}'. "
            f"IDs disponibles: {[e.get('id') for e in experimentos]}"
        )
    return seleccionados


def validar_dataset_entrada(dataset_path: str) -> str | None:
    """Devuelve un mensaje de error si no hay un dataset real en la ruta; None si es válido."""
    if not dataset_path:
        return "Modo runner requiere --train_dir con el dataset real (no se generan datos)."
    if not os.path.isdir(dataset_path):
        return f"El directorio de entrada no existe: {dataset_path}"
    hay_parquet = any(
        f.endswith(".parquet") for _, _, files in os.walk(dataset_path) for f in files
    )
    if not hay_parquet:
        return f"No se encontraron archivos .parquet en: {dataset_path}"
    return None


def resultado_desde_record(
    exp: dict[str, Any],
    run_id: str,
    record_data: dict[str, Any],
    train_seconds: float,
    record_file: str,
    preds_file: str,
) -> dict[str, Any]:
    """Convierte un run_record (C3) en la fila de resultado del experimento."""
    exp_id = exp["id"]
    model_name = exp["model_name"]
    variant = exp.get("variant", "V2")
    usa_pesos = exp.get("usa_pesos", "si")
    # Al consolidar desde S3 no hay cronómetro propio: se usa el tiempo del run_record.
    elapsed = train_seconds or float(record_data.get("segundos_entrenamiento") or 0.0)

    metricas_cv = record_data.get("metricas_cv", {})
    cv_mean = float(metricas_cv.get("cv_pr_auc_mean", 0.0) or 0.0)
    train_pr_auc = float(metricas_cv.get("train_pr_auc", 0.0) or 0.0)
    # Los run_record anteriores a la métrica no la traen: queda None y el selector
    # decide entonces por PR-AUC, en vez de tratarlos como recall 0.
    recall_mean = metricas_cv.get("cv_recall_1pct_mean")
    recall_mean = None if recall_mean is None else float(recall_mean)
    recall_std = float(metricas_cv.get("cv_recall_1pct_std") or 0.0)
    raw_folds = metricas_cv.get("cv_pr_auc_folds", metricas_cv.get("cv_pr_auc_fold"))
    if isinstance(raw_folds, list):
        fold_scores = [float(x) for x in raw_folds if x is not None]
    else:
        fold_scores = []
    if not fold_scores:
        fold_scores = [
            float(metricas_cv[f"cv_pr_auc_fold_{i}"])
            for i in range(5)
            if metricas_cv.get(f"cv_pr_auc_fold_{i}") is not None
        ]
    cv_std = float(np.std(fold_scores)) if fold_scores else 0.0

    best_params = (
        record_data.get("hiperparametros_ganadores")
        or record_data.get("hiperparametros_optimos")
        or {}
    )

    return {
        "id": exp_id,
        "run_id": run_id,
        "model_name": model_name,
        "variant": variant,
        "usa_pesos": usa_pesos,
        "priority": exp.get("priority", "MUST"),
        "description": exp.get("description", ""),
        "status": "SUCCESS",
        "cv_pr_auc_mean": cv_mean,
        "cv_pr_auc_std": cv_std,
        "cv_recall_1pct_mean": recall_mean,
        "cv_recall_1pct_std": recall_std,
        "cv_folds": fold_scores,
        "train_pr_auc": train_pr_auc,
        "overfit_gap": round(train_pr_auc - cv_mean, 4),
        "train_seconds": elapsed,
        "best_params": best_params,
        "record_file": record_file,
        "preds_file": preds_file,
    }


def construir_run_id(exp: dict[str, Any], run_tag: str = "") -> str:
    """run_id determinista de un experimento en modo runner (clave de la reanudación)."""
    pesos = "w1" if exp.get("usa_pesos", "si") == "si" else "w0"
    run_id = (
        f"ssco-run-{exp['id']}-{exp['model_name'].lower()}"
        f"-{exp.get('variant', 'V2').lower()}-{pesos}"
    )
    return f"{run_id}-{run_tag}" if run_tag else run_id


def ejecutar_experimento_runner(
    exp: dict[str, Any],
    dataset_path: str,
    output_base_dir: str,
    seed: int,
    dataset_version: str,
    run_tag: str = "",
) -> dict[str, Any]:
    """Ejecuta un experimento directamente en el entorno de cómputo local/runner."""
    exp_id = exp["id"]
    model_name = exp["model_name"]
    variant = exp.get("variant", "V2")
    usa_pesos = exp.get("usa_pesos", "si")

    run_id = construir_run_id(exp, run_tag)

    model_dir = os.path.join(output_base_dir, "models", run_id)
    preds_dir = os.path.join(output_base_dir, "predictions")
    records_dir = os.path.join(output_base_dir, "run_records")
    os.makedirs(model_dir, exist_ok=True)
    os.makedirs(preds_dir, exist_ok=True)
    os.makedirs(records_dir, exist_ok=True)

    preds_file = os.path.join(preds_dir, f"predictions_{run_id}.parquet")
    record_file = os.path.join(records_dir, f"run_record_{run_id}.json")

    cli_args = [
        "--train_dir",
        dataset_path,
        "--model_dir",
        model_dir,
        "--output_dir",
        output_base_dir,
        "--run_id",
        run_id,
        "--model_name",
        model_name,
        "--variant",
        variant,
        "--usa_pesos",
        usa_pesos,
        "--dataset_version",
        dataset_version,
        "--seed",
        str(seed),
        "--ruta_salida_predicciones",
        preds_file,
        "--ruta_salida_run_record",
        record_file,
    ]

    param_grid = exp.get("hyperparameters", {}).get("param_grid")
    if param_grid and isinstance(param_grid, dict):
        cli_args.extend(["--param_grid_json", json.dumps(param_grid)])

    if exp.get("neg_ratio"):
        cli_args.extend(["--neg_ratio", str(int(exp["neg_ratio"]))])

    t0 = time.time()
    try:
        ret = train_main(cli_args)
        elapsed = round(time.time() - t0, 2)
        if ret != 0:
            return {
                "id": exp_id,
                "run_id": run_id,
                "model_name": model_name,
                "variant": variant,
                "usa_pesos": usa_pesos,
                "status": "FAILED",
                "error": f"train_main retornó código {ret}",
                "train_seconds": elapsed,
            }

        # Leer run_record.json generado
        with open(record_file, "r", encoding="utf-8") as f:
            record_data = json.loads(f.readline().strip())

        return resultado_desde_record(
            exp, run_id, record_data, elapsed, record_file, preds_file
        )
    except Exception as err:  # noqa: BLE001
        return {
            "id": exp_id,
            "run_id": run_id,
            "model_name": model_name,
            "variant": variant,
            "usa_pesos": usa_pesos,
            "status": "FAILED",
            "error": str(err),
            "train_seconds": round(time.time() - t0, 2),
        }


def _s3_client() -> Any:
    import boto3

    return boto3.client("s3")


def _claves_s3(run_id: str) -> dict[str, str]:
    return {
        "record": f"model_runs/run_id={run_id}/run_record.json",
        "preds": f"model_outputs/predictions/predictions_{run_id}.parquet",
        "model": f"model_artifacts/{run_id}/output/model.tar.gz",
        "metrics": f"model_metrics/run_id={run_id}/metrics.json",
        "explain": f"model_explainability/run_id={run_id}/explicabilidad.csv",
    }


def publicar_metricas_s3(bucket: str, preds_file: str, clave: str) -> None:
    """Escribe las métricas de test (C4) en NDJSON para la tabla model_metrics de Athena."""
    import pandas as pd

    try:
        from src.models.evaluation.metrics import export_metrics_flat
    except ImportError:
        from evaluation.metrics import export_metrics_flat  # type: ignore[no-redef]

    df = pd.read_parquet(preds_file)
    # compute_metrics rechaza filas de train: solo se evalúa test.
    if "split" in df.columns:
        df = df[df["split"].astype(str).str.lower() == "test"]
    export_metrics_flat(df, f"s3://{bucket}/{clave}", n_bootstrap=500)


def publicar_resultado_s3(
    bucket: str, run_id: str, record_file: str, preds_file: str, model_dir: str
) -> None:
    """Sube a S3 los productos de un experimento apenas termina (sobrevive a caídas)."""
    claves = _claves_s3(run_id)
    s3 = _s3_client()
    s3.upload_file(record_file, bucket, claves["record"])
    if os.path.isfile(preds_file):
        s3.upload_file(preds_file, bucket, claves["preds"])
    modelo = os.path.join(model_dir, "model.tar.gz")
    if os.path.isfile(modelo):
        s3.upload_file(modelo, bucket, claves["model"])
    # Las métricas van antes que la explicabilidad: si ésta falla (permiso), no las arrastra.
    if os.path.isfile(preds_file):
        publicar_metricas_s3(bucket, preds_file, claves["metrics"])
    explicabilidad = os.path.join(model_dir, "explicabilidad.csv")
    if os.path.isfile(explicabilidad):
        s3.upload_file(explicabilidad, bucket, claves["explain"])


def buscar_resultado_s3(
    bucket: str, exp: dict[str, Any], run_id: str, output_dir: str
) -> dict[str, Any] | None:
    """Si el experimento ya terminó en una corrida anterior, devuelve su resultado."""
    claves = _claves_s3(run_id)
    local = os.path.join(output_dir, "run_records", f"run_record_{run_id}.json")
    os.makedirs(os.path.dirname(local), exist_ok=True)
    try:
        _s3_client().download_file(bucket, claves["record"], local)
        with open(local, "r", encoding="utf-8") as f:
            record = json.loads(f.readline().strip())
    except Exception:  # noqa: BLE001
        return None
    return resultado_desde_record(
        exp,
        run_id,
        record,
        0.0,
        local,
        f"s3://{bucket}/{claves['preds']}",
    )


def recolectar_resultados_s3(
    bucket: str, experimentos: list[dict[str, Any]], run_tag: str, output_dir: str
) -> list[dict[str, Any]]:
    """Reúne el resultado publicado de cada experimento; los ausentes cuentan como FALLÓ."""
    resultados = []
    for exp in experimentos:
        run_id = construir_run_id(exp, run_tag)
        res = buscar_resultado_s3(bucket, exp, run_id, output_dir)
        if res is None:
            res = {
                "id": exp["id"],
                "run_id": run_id,
                "model_name": exp["model_name"],
                "variant": exp.get("variant", "V2"),
                "usa_pesos": exp.get("usa_pesos", "si"),
                "status": "FAILED",
                "error": "sin resultado publicado en S3",
            }
        resultados.append(res)
    return resultados


def generar_graficos_experimento(res: dict[str, Any], output_dir: str) -> str | None:
    """Genera los gráficos de un experimento desde sus predicciones; None si no se pudo."""
    try:
        import pandas as pd

        try:
            from src.models.evaluation.visualizations import save_all
        except ImportError:
            from evaluation.visualizations import save_all  # type: ignore[no-redef]

        destino = os.path.join(output_dir, "plots", res["run_id"])
        df = pd.read_parquet(res["preds_file"])
        etiqueta = f"{res['id']} {res['model_name']} {res.get('variant', '')}"
        save_all(
            [{"label": etiqueta, "df": df}],
            destino,
            run_id=res["run_id"],
            champion_label=etiqueta,
        )
        return destino
    except Exception as err:  # noqa: BLE001
        print(f"[WARN] No se pudieron generar los gráficos de {res.get('id')}: {err}")
        return None


def generar_grafico_leaderboard(
    resultados: list[dict[str, Any]], campeon_info: dict[str, Any], output_dir: str
) -> str | None:
    """Dibuja el leaderboard como PNG en output_dir; None si no se pudo."""
    try:
        import matplotlib.pyplot as plt

        try:
            from src.models.evaluation.visualizations import plot_leaderboard
        except ImportError:
            from evaluation.visualizations import plot_leaderboard  # type: ignore[no-redef]

        fig = plot_leaderboard(resultados, campeon_info.get("campeon_id"))
        ruta = os.path.join(output_dir, "leaderboard.png")
        os.makedirs(output_dir, exist_ok=True)
        fig.savefig(ruta, dpi=150, bbox_inches="tight")
        plt.close(fig)
        return ruta
    except Exception as err:  # noqa: BLE001
        print(f"[WARN] No se pudo generar el gráfico del leaderboard: {err}")
        return None


def publicar_archivos_s3(bucket: str, prefijo: str, archivos: list[str]) -> None:
    """Sube archivos sueltos (gráficos) bajo un prefijo de S3."""
    s3 = _s3_client()
    for ruta in archivos:
        s3.upload_file(ruta, bucket, f"{prefijo}/{os.path.basename(ruta)}")


def publicar_leaderboard_s3(
    bucket: str, run_tag: str, resultados: list[dict[str, Any]], dataset_version: str
) -> None:
    """Publica el leaderboard parcial en S3 tras cada experimento."""
    campeon = seleccionar_modelo_campeon(resultados)
    md = generar_leaderboard_markdown(resultados, campeon, dataset_version)
    cuerpo = json.dumps(
        {
            "dataset_version": dataset_version,
            "campeon": campeon,
            "experimentos": resultados,
        },
        indent=2,
        ensure_ascii=False,
    )
    s3 = _s3_client()
    prefijo = f"model_leaderboards/tag={run_tag or 'sin-tag'}"
    s3.put_object(Bucket=bucket, Key=f"{prefijo}/leaderboard.md", Body=md.encode())
    s3.put_object(
        Bucket=bucket, Key=f"{prefijo}/leaderboard.json", Body=cuerpo.encode()
    )


def publicar_modelo_vigente(bucket: str, run_id: str, dataset_version: str) -> None:
    """Deja el PipelineModel del campeón como carpeta S3 y apunta actual.json a ella.

    El job 08 carga una carpeta, no el model.tar.gz que deja SageMaker.
    shortcut: consolidar un tag viejo apunta de nuevo a su campeón; guardar un puntero por tag si hace falta.
    """
    s3 = _s3_client()
    base = f"model_artifacts/{run_id}"
    with tempfile.TemporaryDirectory() as tmp:
        tar = os.path.join(tmp, "model.tar.gz")
        s3.download_file(bucket, f"{base}/output/model.tar.gz", tar)
        with tarfile.open(tar) as t:
            t.extractall(tmp, filter="data")
        for raiz, _, archivos in os.walk(os.path.join(tmp, "spark_model")):
            for a in archivos:
                if not a.endswith(".crc"):
                    ruta = os.path.join(raiz, a)
                    s3.upload_file(ruta, bucket, f"{base}/{os.path.relpath(ruta, tmp)}")
    puntero = {
        "run_id": run_id,
        "model_uri": f"s3://{bucket}/{base}/spark_model/",
        "dataset_version": dataset_version,
    }
    s3.put_object(
        Bucket=bucket,
        Key="model_artifacts/actual.json",
        Body=json.dumps(puntero).encode(),
    )


def publicar_campeon_vigente(
    bucket: str, resultados: list[dict[str, Any]], dataset_version: str
) -> None:
    """Publica el campeón de la tanda como modelo vigente (ver publicar_modelo_vigente)."""
    campeon_id = seleccionar_modelo_campeon(resultados).get("campeon_id")
    campeon = next(
        (r for r in resultados if r["id"] == campeon_id and "record_file" in r), None
    )
    if campeon is None:
        return
    # La versión con la que se entrenó manda: el job 08 la compara con la de inference_inputs.
    with open(campeon["record_file"], encoding="utf-8") as f:
        version = json.load(f).get("dataset_version") or dataset_version
    publicar_modelo_vigente(bucket, campeon["run_id"], version)


def seleccionar_modelo_campeon(
    resultados: list[dict[str, Any]],
) -> dict[str, Any]:
    """Selecciona el modelo campeón y su retador.

    Regla de decisión:
    1. Son candidatos los experimentos V2 que terminaron con éxito, con o sin pesos.
       Un V1 (benchmark con fuga) nunca es candidato.
    2. Gana el mayor recall al 1 % en validación cruzada (cv_recall_1pct_mean).
    3. Si empatan, decide el mayor PR-AUC en validación cruzada (cv_pr_auc_mean).
    4. Si siguen empatados, gana LR por parsimonia.
    El retador es el segundo de ese orden.
    """
    candidatos = [
        r
        for r in resultados
        if r.get("status") == "SUCCESS" and r.get("variant") == "V2"
    ]
    # Si algún candidato viene de un run_record sin recall (corrida reanudada), se
    # ordena a todos por PR-AUC: un recall ausente no es un recall 0.
    con_recall = all(r.get("cv_recall_1pct_mean") is not None for r in candidatos)
    candidatos = sorted(
        candidatos,
        key=lambda r: (
            (r.get("cv_recall_1pct_mean") or 0.0) if con_recall else 0.0,
            r.get("cv_pr_auc_mean") or 0.0,
            r.get("model_name") == "LR",
        ),
        reverse=True,
    )
    campeon = candidatos[0] if candidatos else {}
    retador = candidatos[1] if len(candidatos) > 1 else {}

    def _ficha(r: dict[str, Any]) -> str:
        return (
            f"{r.get('model_name')} ({r.get('id')}) con recall al 1 % de "
            f"{r.get('cv_recall_1pct_mean') or 0.0:.4f} y PR-AUC de "
            f"{r.get('cv_pr_auc_mean') or 0.0:.4f}"
        )

    if retador:
        motivo = (
            f"Gana {_ficha(campeon)}, frente a {_ficha(retador)}; el orden es por recall "
            "al 1 % en validación cruzada, luego PR-AUC y, en empate, LR por parsimonia."
        )
    elif campeon:
        motivo = (
            f"Solo {_ficha(campeon)} tiene un resultado válido entre los candidatos V2. "
            "No hubo comparación: repetir los experimentos que fallaron."
        )
    else:
        motivo = "Ningún candidato V2 terminó con éxito: no hay campeón."
    if candidatos and not con_recall:
        motivo += (
            " Hay candidatos sin recall al 1 % registrado (corridas anteriores): "
            "se decidió solo por PR-AUC."
        )

    return {
        "campeon_id": campeon.get("id", "N/A"),
        "campeon_model": campeon.get("model_name", "N/A"),
        "campeon_pr_auc": campeon.get("cv_pr_auc_mean") or 0.0,
        "campeon_recall_1pct": campeon.get("cv_recall_1pct_mean") or 0.0,
        "retador_id": retador.get("id", "N/A"),
        "retador_model": retador.get("model_name", "N/A"),
        "retador_pr_auc": retador.get("cv_pr_auc_mean") or 0.0,
        "retador_recall_1pct": retador.get("cv_recall_1pct_mean") or 0.0,
        "justificacion": motivo,
    }


def generar_leaderboard_markdown(
    resultados: list[dict[str, Any]],
    campeon_info: dict[str, Any],
    dataset_version: str,
) -> str:
    """Genera una tabla comparativa formal en Markdown para GitHub Step Summary y reportes."""
    ordenados = sorted(
        resultados,
        key=lambda x: (
            x.get("status") == "SUCCESS",
            x.get("cv_recall_1pct_mean") or 0.0,
            x.get("cv_pr_auc_mean") or 0.0,
        ),
        reverse=True,
    )

    lines = [
        "# Leaderboard Oficial de Experimentos SSCO — SUNAT Risk Scoring",
        "",
        f"**Versión de Dataset:** `{dataset_version}` | **Métrica Primaria:** `Recall@1 % (CV)`",
        "",
        "| Rank | ID | Algoritmo | Variante | Pesos | CV Recall@1 % (Media ± Desv) | CV PR-AUC (Media ± Desv) | Train PR-AUC | Overfit Gap | Tiempo (s) | Rol / Propósito |",
        "| :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
    ]

    for rank, r in enumerate(ordenados, 1):
        r_id = r.get("id", "N/A")
        model = r.get("model_name", "N/A")
        variant = r.get("variant", "N/A")
        pesos = r.get("usa_pesos", "N/A")
        status = r.get("status", "N/A")

        if status == "SUCCESS":
            cv_mean = r.get("cv_pr_auc_mean", 0.0)
            cv_std = r.get("cv_pr_auc_std", 0.0)
            rec_mean = r.get("cv_recall_1pct_mean") or 0.0
            rec_std = r.get("cv_recall_1pct_std") or 0.0
            train_auc = r.get("train_pr_auc", 0.0)
            gap = r.get("overfit_gap", 0.0)
            t_sec = r.get("train_seconds", 0.0)

            es_campeon = r_id == campeon_info.get("campeon_id")
            badge = (
                "🏆 **CHAMPION**"
                if es_campeon
                else ("Candidato Oficial" if variant == "V2" else "Benchmark Techo")
            )

            lines.append(
                f"| {rank} | `{r_id}` | **{model}** | `{variant}` | `{pesos}` | **{rec_mean:.4f}** (±{rec_std:.3f}) | {cv_mean:.4f} (±{cv_std:.3f}) | {train_auc:.4f} | {gap:+.4f} | {t_sec:.1f}s | {badge} |"
            )
        elif status == "DISPATCHED":
            lines.append(
                f"| {rank} | `{r_id}` | **{model}** | `{variant}` | `{pesos}` | *En ejecución (SageMaker)* | - | - | - | - | AWS Job Despachado |"
            )
        else:
            lines.append(
                f"| {rank} | `{r_id}` | **{model}** | `{variant}` | `{pesos}` | *FALLÓ* | - | - | - | - | Error: {r.get('error', 'Desconocido')} |"
            )

    lines.extend(
        [
            "",
            "## Justificación de Selección de Modelo",
            "",
            "> [!IMPORTANT]",
            f"> **Modelo Campeón Seleccionado:** `{campeon_info.get('campeon_model')}` (Experimento `{campeon_info.get('campeon_id')}`)",
            "> ",
            f"> {campeon_info.get('justificacion')}",
            "",
        ]
    )

    return "\n".join(lines)


def main(args_list: list[str] | None = None) -> int:
    """Punto de entrada CLI para el orquestador de experimentos."""
    parser = argparse.ArgumentParser(
        description="Orquestador Automatizado de Experimentos SSCO"
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/experiments.yml",
        help="Ruta al archivo YAML de experimentos",
    )
    parser.add_argument(
        "--target",
        type=str,
        choices=["runner", "sagemaker", "consolidar"],
        default="runner",
        help=(
            "Entorno de ejecución: runner (local/CI), sagemaker (AWS) o consolidar "
            "(arma el leaderboard con los resultados ya publicados en S3)"
        ),
    )
    parser.add_argument(
        "--experiments",
        type=str,
        default="ALL",
        help="Filtro de experimentos: ALL o lista separada por comas (e.g. E1,E2)",
    )
    parser.add_argument(
        "--train_dir",
        type=str,
        default=os.getenv("SM_CHANNEL_TRAIN", ""),
        help="Ruta o URI S3 al dataset de entrada",
    )
    parser.add_argument(
        "--output_dir",
        type=str,
        default=os.getenv("SM_OUTPUT_DATA_DIR", "./data/output/orchestrator"),
        help="Directorio base para guardar salidas y artefactos",
    )
    parser.add_argument(
        "--dataset_version",
        type=str,
        default="",
        help="Sobrescribe dataset_version del YAML",
    )
    parser.add_argument(
        "--publicar_s3",
        type=str,
        choices=["si", "no"],
        default="no",
        help="Publicar cada resultado en el bucket Gold apenas termine (runner)",
    )
    parser.add_argument(
        "--publicar_leaderboard",
        type=str,
        choices=["si", "no"],
        default="si",
        help="Publicar el leaderboard parcial tras cada experimento (usar 'no' si "
        "varios procesos comparten el run_tag y otro job consolida)",
    )
    parser.add_argument(
        "--graficos",
        type=str,
        choices=["si", "no"],
        default="no",
        help="Generar los gráficos de cada experimento (y publicarlos si --publicar_s3 si)",
    )
    parser.add_argument(
        "--reanudar",
        type=str,
        choices=["si", "no"],
        default="no",
        help="Omitir experimentos cuyo run_record ya existe en S3 con el mismo run_tag",
    )
    parser.add_argument(
        "--sagemaker_instance_type",
        type=str,
        default="ml.m5.4xlarge",
        help="Tipo de instancia de los Training Jobs de SageMaker",
    )
    parser.add_argument(
        "--run_tag",
        type=str,
        default="",
        help="Sufijo para los run_id de SageMaker (permite repetir corridas)",
    )
    parser.add_argument(
        "--gold_bucket",
        type=str,
        default=os.getenv("GOLD_BUCKET", "sunat-risk-scoring-gold"),
        help="Bucket S3 Gold para artefactos de SageMaker",
    )
    parser.add_argument(
        "--role_arn",
        type=str,
        default=os.getenv("SAGEMAKER_ROLE_ARN", ""),
        help="Rol IAM de ejecución para SageMaker",
    )
    parser.add_argument(
        "--output_summary_file",
        type=str,
        default="",
        help="Ruta de archivo para guardar el reporte Markdown (e.g. GITHUB_STEP_SUMMARY)",
    )

    args, desconocidos = parser.parse_known_args(args_list)
    if desconocidos:
        print(f"[WARN] Argumentos ignorados: {desconocidos}")

    print(f"[INFO] Cargando configuración desde: {args.config}")
    config = cargar_configuracion(args.config)

    dataset_version = args.dataset_version or str(config.get("dataset_version", "v1"))
    seed = int(config.get("seed", 42))
    todos_exp = config.get("experiments", [])

    seleccionados = filtrar_experimentos(todos_exp, args.experiments)
    print(
        f"[INFO] Experimentos a ejecutar ({len(seleccionados)}): {[e['id'] for e in seleccionados]}"
    )
    print(f"[INFO] Target de ejecución: {args.target}")

    if args.target == "sagemaker":
        # Un único Training Job corre toda la matriz en AWS; este proceso solo lo lanza
        # y no queda esperando: GitHub Actions no es necesario para que termine.
        try:
            resp = lanzar_orquestador_sagemaker(
                run_tag=args.run_tag,
                experiments=args.experiments,
                dataset_version=dataset_version,
                instance_type=args.sagemaker_instance_type,
                role_arn=args.role_arn or None,
                gold_bucket=args.gold_bucket,
            )
        except Exception as err:  # noqa: BLE001
            print(f"[ERROR] No se pudo lanzar el Training Job: {err}", file=sys.stderr)
            return 1
        print(f"[SUCCESS] Training Job: {resp.get('TrainingJobArn', 'N/A')}")
        print(
            f"[INFO] Resultados en s3://{args.gold_bucket}/model_leaderboards/"
            f"tag={args.run_tag or 'sin-tag'}/ y model_runs/."
        )
        return 0

    publicar = args.publicar_s3 == "si"
    resultados: list[dict[str, Any]] = []

    if args.target == "consolidar":
        resultados = recolectar_resultados_s3(
            args.gold_bucket, seleccionados, args.run_tag, args.output_dir
        )
        try:
            publicar_leaderboard_s3(
                args.gold_bucket, args.run_tag, resultados, dataset_version
            )
        except Exception as err:  # noqa: BLE001
            print(f"[WARN] No se pudo publicar el leaderboard: {err}")
        seleccionados = []

    dataset_path = args.train_dir
    if args.target == "runner":
        error_dataset = validar_dataset_entrada(dataset_path)
        if error_dataset:
            print(f"[ERROR] {error_dataset}", file=sys.stderr)
            return 2

    for exp in seleccionados:
        exp_id = exp["id"]
        print("\n=======================================================")
        print(f"  Ejecutando Experimento {exp_id}: {exp.get('description', '')}")
        print("=======================================================")

        res = None
        if publicar and args.reanudar == "si":
            run_id = construir_run_id(exp, args.run_tag)
            res = buscar_resultado_s3(args.gold_bucket, exp, run_id, args.output_dir)
            if res:
                print(f"[INFO] {exp_id} ya existe en S3; se omite (reanudar).")

        if res is None:
            res = ejecutar_experimento_runner(
                exp=exp,
                dataset_path=dataset_path,
                output_base_dir=args.output_dir,
                seed=seed,
                dataset_version=dataset_version,
                run_tag=args.run_tag,
            )
            if publicar and res.get("status") == "SUCCESS":
                try:
                    publicar_resultado_s3(
                        args.gold_bucket,
                        res["run_id"],
                        res["record_file"],
                        res["preds_file"],
                        os.path.join(args.output_dir, "models", res["run_id"]),
                    )
                except Exception as err:  # noqa: BLE001
                    print(f"[WARN] No se pudo publicar {exp_id} en S3: {err}")
        if args.graficos == "si" and res.get("status") == "SUCCESS":
            carpeta = (
                generar_graficos_experimento(res, args.output_dir)
                if os.path.isfile(str(res.get("preds_file", "")))
                else None
            )
            if carpeta and publicar:
                try:
                    publicar_archivos_s3(
                        args.gold_bucket,
                        f"model_reports/run_id={res['run_id']}",
                        [os.path.join(carpeta, f) for f in sorted(os.listdir(carpeta))],
                    )
                except Exception as err:  # noqa: BLE001
                    print(
                        f"[WARN] No se pudieron publicar los gráficos de {exp_id}: {err}"
                    )
        resultados.append(res)
        print(f"[STATUS] Experimento {exp_id} -> {res.get('status')}")

        if publicar and args.publicar_leaderboard == "si":
            try:
                publicar_leaderboard_s3(
                    args.gold_bucket, args.run_tag, resultados, dataset_version
                )
            except Exception as err:  # noqa: BLE001
                print(f"[WARN] No se pudo publicar el leaderboard parcial: {err}")

    # Determinar Campeón y Leaderboard
    campeon_info = seleccionar_modelo_campeon(resultados)
    md_summary = generar_leaderboard_markdown(resultados, campeon_info, dataset_version)

    print("\n" + "=" * 60)
    print("                 LEADERBOARD FINAL")
    print("=" * 60)
    print(md_summary)

    # Guardar Leaderboard en JSON y Markdown
    os.makedirs(args.output_dir, exist_ok=True)
    json_path = os.path.join(args.output_dir, "leaderboard.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "dataset_version": dataset_version,
                "campeon": campeon_info,
                "experimentos": resultados,
            },
            f,
            indent=2,
            ensure_ascii=False,
        )

    leaderboard_md_path = os.path.join(args.output_dir, "leaderboard.md")
    with open(leaderboard_md_path, "w", encoding="utf-8") as f:
        f.write(md_summary)

    # Solo una tanda completa: con --experiments parcial el campeón podría ser peor que el vigente.
    if (publicar or args.target == "consolidar") and len(resultados) == len(todos_exp):
        try:
            publicar_campeon_vigente(args.gold_bucket, resultados, dataset_version)
        except Exception as err:  # noqa: BLE001
            print(f"[WARN] No se pudo publicar el modelo vigente: {err}")

    if args.target == "consolidar":
        png = generar_grafico_leaderboard(resultados, campeon_info, args.output_dir)
        if png:
            try:
                publicar_archivos_s3(
                    args.gold_bucket,
                    f"model_leaderboards/tag={args.run_tag or 'sin-tag'}",
                    [png],
                )
            except Exception as err:  # noqa: BLE001
                print(f"[WARN] No se pudo publicar el gráfico del leaderboard: {err}")

    summary_file = args.output_summary_file or os.getenv("GITHUB_STEP_SUMMARY", "")
    if summary_file and os.path.abspath(summary_file) != os.path.abspath(
        leaderboard_md_path
    ):
        summary_dir = os.path.dirname(os.path.abspath(summary_file))
        if summary_dir:
            os.makedirs(summary_dir, exist_ok=True)
        with open(summary_file, "w", encoding="utf-8") as f:
            f.write(md_summary)
        print(
            f"\n[INFO] Leaderboard guardado en: {leaderboard_md_path}, {summary_file} y {json_path}"
        )
    else:
        print(f"\n[INFO] Leaderboard guardado en: {leaderboard_md_path} y {json_path}")

    # Si algún experimento falló, retornar 1
    if any(r.get("status") == "FAILED" for r in resultados):
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
