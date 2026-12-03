"""reportar_estado.sh: copia de cada aviso en gold/pipeline_eventos/ (con `aws` simulado)."""

import json
import os
import subprocess
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "reportar_estado.sh"

LOTE = [
    {"carga_id": "c1", "fuente": "padron_ruc", "periodo": "2026-04", "resultado": "ok"},
    {
        "carga_id": "c2",
        "fuente": "see",
        "periodo": "-",
        "resultado": "rechazada",
        "motivo": "columnas",
    },
]


def _correr(tmp_path, estado, detalle=""):
    lote = tmp_path / "cargas_lote.json"
    lote.write_text(json.dumps(LOTE))
    stub = tmp_path / "bin"
    stub.mkdir()
    # Guarda el destino y lo que llega por stdin a `aws s3 cp - <destino>`.
    (stub / "aws").write_text(
        f'#!/usr/bin/env bash\necho "$4" > {tmp_path}/destino\ncat > {tmp_path}/cuerpo\n'
    )
    (stub / "aws").chmod(0o755)
    env = {
        **os.environ,
        "PATH": f"{stub}:{os.environ['PATH']}",
        "GOLD_BUCKET": "gold",
        "GITHUB_RUN_ID": "7",
        "GITHUB_RUN_ATTEMPT": "1",
        "RUN_URL": "https://run",
    }
    env.pop("SUPABASE_FUNCTIONS_URL", None)
    res = subprocess.run(
        ["bash", str(SCRIPT), estado, detalle, str(lote)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stderr
    filas = [json.loads(l) for l in (tmp_path / "cuerpo").read_text().splitlines()]
    return (tmp_path / "destino").read_text().strip(), filas


def test_intake_guarda_todas_las_cargas_con_su_resultado(tmp_path):
    destino, filas = _correr(tmp_path, "intake")
    assert destino == "s3://gold/pipeline_eventos/7-1-intake.json"
    assert [(f["carga_id"], f["estado"], f["detalle"]) for f in filas] == [
        ("c1", "pendientes", ""),
        ("c2", "rechazada", "columnas"),
    ]
    assert filas[0]["run_url"] == "https://run" and filas[0]["ts"].endswith("Z")


def test_etapa_guarda_solo_las_cargas_ok(tmp_path):
    destino, filas = _correr(tmp_path, "error", "El pipeline falló en silver")
    assert destino == "s3://gold/pipeline_eventos/7-1-error.json"
    assert [(f["carga_id"], f["estado"], f["detalle"]) for f in filas] == [
        ("c1", "error", "El pipeline falló en silver")
    ]
