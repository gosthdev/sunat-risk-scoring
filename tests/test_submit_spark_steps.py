"""05_submit_spark_steps.sh: reintentos y publicación staging -> ruta viva (con `aws` simulado)."""

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "src" / "spark" / "jobs" / "05_submit_spark_steps.sh"
STUBS = ROOT / "tests" / "stubs"


def _ejecutar(tmp_path, estados, step="03_feature_gold", extra_env=None):
    log = tmp_path / "aws.log"
    log.write_text("")
    states = tmp_path / "states"
    states.write_text("\n".join(estados) + "\n")
    # Sin GITHUB_STEP_SUMMARY: en CI los Job Runs simulados aparecían en el resumen real.
    env = {
        **{k: v for k, v in os.environ.items() if k != "GITHUB_STEP_SUMMARY"},
        "PATH": f"{STUBS}:{os.environ['PATH']}",
        "AWS_LOG": str(log),
        "AWS_STATES_FILE": str(states),
        "EMR_APPLICATION_ID": "app-1",
        "EMR_EXECUTION_ROLE_ARN": "arn:aws:iam::1:role/emr",
        "POLL_INTERVAL_SECONDS": "0",
        "RETRY_BACKOFF_SECONDS": "0",
        "STEP_MAX_ATTEMPTS": "2",
        "LOG_FETCH_WAIT_SECONDS": "0",
        **(extra_env or {}),
    }
    res = subprocess.run(
        ["bash", str(SCRIPT), "--only-steps", step],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    return res, log.read_text().splitlines()


def _lanzamientos(llamadas):
    return [c for c in llamadas if c.startswith("emr-serverless start-job-run")]


def _syncs(llamadas):
    return [c for c in llamadas if c.startswith("s3 sync")]


def test_exito_publica_staging_a_la_ruta_viva(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"])
    assert res.returncode == 0, res.stderr
    assert len(_lanzamientos(llamadas)) == 1
    origen = "s3://sunat-risk-scoring-gold/_staging/ruc_features/"
    destino = "s3://sunat-risk-scoring-gold/ruc_features/"
    assert _syncs(llamadas) == [
        f"s3 sync {origen} {destino} --delete --copy-props none --only-show-errors"
    ]


def test_un_fallo_se_reintenta_y_luego_publica(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["FAILED", "SUCCESS"])
    assert res.returncode == 0, res.stderr
    assert len(_lanzamientos(llamadas)) == 2
    assert len(_syncs(llamadas)) == 1


def test_fallo_persistente_no_publica_y_conserva_lo_vigente(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["FAILED"])
    assert res.returncode == 1
    assert len(_lanzamientos(llamadas)) == 2
    assert _syncs(llamadas) == []
    assert "Athena sigue sirviendo la última versión válida" in res.stderr


def test_sin_salida_obligatoria_en_staging_no_publica(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path, ["SUCCESS"], extra_env={"AWS_EMPTY_STAGING": "1"}
    )
    assert res.returncode == 1
    assert _syncs(llamadas) == []


def test_silver_publica_todas_las_salidas(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], step="02_clean_silver")
    assert res.returncode == 0, res.stderr
    destinos = sorted(c.split()[3] for c in _syncs(llamadas))
    assert destinos == [
        "s3://sunat-risk-scoring-silver/ordenes_compra/",
        "s3://sunat-risk-scoring-silver/padron_ruc/",
        "s3://sunat-risk-scoring-silver/quality_report/",
        "s3://sunat-risk-scoring-silver/quarantine_ordenes_compra/",
        "s3://sunat-risk-scoring-silver/quarantine_padron_ruc/",
    ]


def test_cuarentena_vacia_limpia_la_ruta_viva_en_vez_de_publicar(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"AWS_EMPTY_MATCH": "quarantine_padron_ruc"},
    )
    assert res.returncode == 0, res.stderr
    destinos = [c.split()[3] for c in _syncs(llamadas)]
    assert "s3://sunat-risk-scoring-silver/quarantine_padron_ruc/" not in destinos
    assert any(
        c.startswith("s3 rm s3://sunat-risk-scoring-silver/quarantine_padron_ruc/ ")
        for c in llamadas
    )


def test_modo_bucket_unico_usa_prefijo_de_capa(tmp_path):
    bucket = "un-solo-bucket"
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        extra_env={
            "RAW_BUCKET": bucket,
            "BRONZE_BUCKET": bucket,
            "SILVER_BUCKET": bucket,
            "GOLD_BUCKET": bucket,
        },
    )
    assert res.returncode == 0, res.stderr
    assert _syncs(llamadas)[0].split()[2:4] == [
        f"s3://{bucket}/_staging/gold/ruc_features/",
        f"s3://{bucket}/gold/ruc_features/",
    ]


def _max_executors(llamadas):
    lanzamiento = _lanzamientos(llamadas)[0]
    return int(lanzamiento.split("spark.dynamicAllocation.maxExecutors=")[1].split()[0])


@pytest.mark.parametrize(
    "raw_gb, esperado",
    [(1, 2), (9, 2), (27, 3), (53, 6), (140, 16), (263, 16), (5000, 16)],
)
def test_executors_crecen_con_el_volumen_del_raw_y_tienen_techo(
    tmp_path, raw_gb, esperado
):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], extra_env={"RAW_GB": str(raw_gb)})
    assert res.returncode == 0, res.stderr
    assert _max_executors(llamadas) == esperado


def test_mide_el_raw_de_las_dos_fuentes_grandes(tmp_path):
    # 2 fuentes x 26,5 GB = 53 GB, el volumen actual -> 6 executors.
    res, llamadas = _ejecutar(
        tmp_path, ["SUCCESS"], extra_env={"AWS_RAW_BYTES": "26500000000"}
    )
    assert res.returncode == 0, res.stderr
    assert "RAW: 53 GB -> maxExecutors=6" in res.stdout
    assert _max_executors(llamadas) == 6


@pytest.mark.parametrize(
    "extra_env, esperado",
    [
        ({"RAW_GB": "1"}, 64),
        ({"RAW_GB": "53"}, 212),
        ({"RAW_GB": "263"}, 1052),
        ({}, 1000),
        ({"RAW_GB": "53", "SHUFFLE_PARTITIONS": "300"}, 300),
    ],
)
def test_particiones_de_shuffle_siguen_al_volumen_del_raw(
    tmp_path, extra_env, esperado
):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], extra_env=extra_env)
    assert res.returncode == 0, res.stderr
    assert f"spark.sql.shuffle.partitions={esperado} " in _lanzamientos(llamadas)[0]


@pytest.mark.parametrize("env", [{}, {"AWS_RAW_LS_ERROR": "1"}])
def test_sin_poder_medir_usa_el_techo(tmp_path, env):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], extra_env=env)
    assert res.returncode == 0, res.stderr
    assert _max_executors(llamadas) == 16


def test_el_techo_es_configurable(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        extra_env={"RAW_GB": "53", "MAX_EXECUTORS_CAP": "3"},
    )
    assert res.returncode == 0, res.stderr
    assert _max_executors(llamadas) == 3


def test_muestra_los_logs_del_driver_al_terminar_el_step(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"])
    assert res.returncode == 0, res.stderr
    descargas = [c for c in llamadas if c.startswith("s3 cp") and "SPARK_DRIVER" in c]
    assert any("/SPARK_DRIVER/stdout.gz" in c for c in descargas)
    assert any("/SPARK_DRIVER/stderr.gz" in c for c in descargas)


def test_un_step_fallido_tambien_muestra_los_logs_del_driver(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path, ["FAILED"], extra_env={"STEP_MAX_ATTEMPTS": "1"}
    )
    assert res.returncode != 0
    assert any("SPARK_DRIVER/stdout.gz" in c for c in llamadas)


def _cancelaciones(llamadas):
    return [c for c in llamadas if c.startswith("emr-serverless cancel-job-run")]


def test_fallo_transitorio_al_consultar_el_estado_no_relanza_el_job(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], extra_env={"AWS_FAIL_FIRST": "2"})
    assert res.returncode == 0, res.stderr
    assert len(_lanzamientos(llamadas)) == 1
    assert _cancelaciones(llamadas) == []


def test_si_no_se_puede_consultar_el_estado_se_cancela_antes_de_reintentar(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        extra_env={"AWS_GET_FAIL": "1", "STEP_MAX_ATTEMPTS": "1"},
    )
    assert res.returncode == 1
    assert len(_cancelaciones(llamadas)) == 1
    assert _syncs(llamadas) == []


def test_error_de_aws_al_listar_staging_no_se_confunde_con_vacio(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"AWS_LS_ERROR": "1"},
    )
    assert res.returncode == 1
    assert "no se pudo listar" in res.stderr
    assert _syncs(llamadas) == []
    # Ningún rm sobre la ruta viva (solo se limpia staging).
    borrados_vivos = [
        c for c in llamadas if c.startswith("s3 rm") and "/_staging/" not in c
    ]
    assert borrados_vivos == []


def test_sync_fallido_se_reintenta_y_avisa_que_la_ruta_pudo_quedar_a_medias(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], extra_env={"AWS_SYNC_FAIL": "1"})
    assert res.returncode == 1
    assert len(_syncs(llamadas)) == 3
    assert "parcialmente actualizada" in res.stderr


def test_piso_de_executors_nunca_supera_el_techo(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        extra_env={
            "RAW_GB": "53",
            "MIN_EXECUTORS": "8",
            "MAX_EXECUTORS_CAP": "3",
        },
    )
    assert res.returncode == 0, res.stderr
    lanzamiento = _lanzamientos(llamadas)[0]
    assert "spark.dynamicAllocation.initialExecutors=3" in lanzamiento
    assert "spark.dynamicAllocation.maxExecutors=3" in lanzamiento


def test_variables_del_driver_llegan_a_emr(tmp_path):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"])
    lanzamiento = _lanzamientos(llamadas)[0]
    assert "driverEnv.GOLD_CORTES=todas" in lanzamiento
    assert "driverEnv.MAX_TASA_CUARENTENA_RUC=0.5" in lanzamiento
    assert "REFERENCIA_REGIONAL" not in lanzamiento

    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="04_regional_gold",
        extra_env={"ANIO_REFERENCIA_REGIONAL": "2025", "MES_REFERENCIA_REGIONAL": "6"},
    )
    assert res.returncode == 0, res.stderr
    lanzamiento = _lanzamientos(llamadas)[0]
    assert "driverEnv.ANIO_REFERENCIA_REGIONAL=2025" in lanzamiento
    assert "driverEnv.MES_REFERENCIA_REGIONAL=6" in lanzamiento


S = "s3://sunat-risk-scoring-silver"


def _destinos(llamadas):
    return sorted(c.split()[3] for c in _syncs(llamadas))


def test_periodos_parciales_publican_solo_esas_particiones(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"PENDING_PERIODS": "padron_ruc=2025-02", "GITHUB_RUN_ID": "987"},
    )
    assert res.returncode == 0, res.stderr
    assert _destinos(llamadas) == [
        f"{S}/padron_ruc/anio=2025/mes=2/",
        f"{S}/quality_report/",
        f"{S}/quarantine_padron_ruc/anio=2025/mes=2/",
    ]
    assert "driverEnv.PENDING_PERIODS=padron_ruc=2025-02" in _lanzamientos(llamadas)[0]
    assert "driverEnv.GITHUB_RUN_ID=987" in _lanzamientos(llamadas)[0]


def test_varios_periodos_van_separados_por_punto_y_coma_al_driver(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"PENDING_PERIODS": "padron_ruc=2025-01,2025-12 ordenes_compra=FULL"},
    )
    assert res.returncode == 0, res.stderr
    lanzamiento = _lanzamientos(llamadas)[0]
    assert (
        "driverEnv.PENDING_PERIODS=padron_ruc=2025-01,2025-12;ordenes_compra=FULL"
        in lanzamiento
    )
    assert f"{S}/padron_ruc/anio=2025/mes=12/" in _destinos(llamadas)


def test_particion_ausente_en_staging_borra_la_del_vivo(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={
            "PENDING_PERIODS": "padron_ruc=2025-02",
            "AWS_EMPTY_MATCH": "quarantine_padron_ruc",
        },
    )
    assert res.returncode == 0, res.stderr
    assert f"{S}/quarantine_padron_ruc/anio=2025/mes=2/" not in _destinos(llamadas)
    assert any(
        c.startswith(f"s3 rm {S}/quarantine_padron_ruc/anio=2025/mes=2/ ")
        for c in llamadas
    )


def test_fuente_full_sincroniza_la_tabla_completa_con_delete(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"PENDING_PERIODS": "ordenes_compra=FULL"},
    )
    assert res.returncode == 0, res.stderr
    assert _destinos(llamadas) == [
        f"{S}/ordenes_compra/",
        f"{S}/quality_report/",
        f"{S}/quarantine_ordenes_compra/",
    ]
    assert all("--delete" in c for c in _syncs(llamadas))


def test_periodos_en_salida_completa_sincronizan_la_tabla_entera(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"PENDING_PERIODS": "ordenes_compra=2025-03"},
    )
    assert res.returncode == 0, res.stderr
    assert f"{S}/ordenes_compra/" in _destinos(llamadas)


def test_pending_periods_vacio_omite_01_y_02(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path, ["SUCCESS"], step="02_clean_silver", extra_env={"PENDING_PERIODS": ""}
    )
    assert res.returncode == 0, res.stderr
    assert _lanzamientos(llamadas) == []
    assert _syncs(llamadas) == []


def test_fuente_nueva_en_el_registro_se_publica_sin_tocar_el_script(tmp_path):
    registro = tmp_path / "fuentes.json"
    registro.write_text(
        '{"compartidos": {}, "fuentes": {"nueva": {"capas": {"silver": {"codigo": [],'
        ' "salidas": [{"ruta": "SILVER_SEE", "publicacion": "particiones"}]}}}}}'
    )
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        step="02_clean_silver",
        extra_env={"FUENTES_JSON": str(registro), "PENDING_PERIODS": "nueva=2025-03"},
    )
    assert res.returncode == 0, res.stderr
    assert _destinos(llamadas) == [f"{S}/quality_report/", f"{S}/see/anio=2025/mes=3/"]


@pytest.mark.parametrize(
    "step,sub",
    [("07_dataset_inferencia", "inference_inputs"), ("08_inferencia", "inferencias")],
)
def test_inferencia_publica_completa_y_tolera_salida_ausente(tmp_path, step, sub):
    res, llamadas = _ejecutar(tmp_path, ["SUCCESS"], step=step)
    assert res.returncode == 0, res.stderr
    assert [c.split()[3] for c in _syncs(llamadas)] == [
        f"s3://sunat-risk-scoring-gold/{sub}/"
    ]
    # Sin modelo / sin meses de inferencia el job no escribe: no es error, se limpia la ruta viva.
    res, llamadas = _ejecutar(
        tmp_path, ["SUCCESS"], step=step, extra_env={"AWS_EMPTY_STAGING": "1"}
    )
    assert res.returncode == 0, res.stderr
    assert _syncs(llamadas) == []
    assert any(
        c.startswith(f"s3 rm s3://sunat-risk-scoring-gold/{sub}/ ") for c in llamadas
    )


def test_gold_cortes_explicito_publica_solo_esas_particiones(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path, ["SUCCESS"], extra_env={"GOLD_CORTES": "202604:2026-04-30"}
    )
    assert res.returncode == 0, res.stderr
    assert _destinos(llamadas) == [
        "s3://sunat-risk-scoring-gold/ruc_features/mes_referencia=202604/"
    ]
    assert "driverEnv.GOLD_CORTES=202604:2026-04-30" in _lanzamientos(llamadas)[0]


def test_gold_cortes_sin_particion_en_staging_no_publica(tmp_path):
    res, llamadas = _ejecutar(
        tmp_path,
        ["SUCCESS"],
        extra_env={"GOLD_CORTES": "202604:2026-04-30", "AWS_EMPTY_STAGING": "1"},
    )
    assert res.returncode != 0
    assert _syncs(llamadas) == []
