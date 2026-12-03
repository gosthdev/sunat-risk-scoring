"""
Cortes de cada versión del dataset: foto mensual del Padrón + fecha de corte de órdenes.

03_feature_gold construye gold/ruc_features con uno o más cortes (una partición
mes_referencia por corte) y 06_dataset_curado elige el corte de su versión. Tener
el mapa en un solo lugar evita que 03 y 06 deriven el mes por separado.
"""

import calendar
import os
import sys
from datetime import date

# v1: techo de referencia (incluye Estado/Condicion en el entrenamiento).
# v2: versión oficial sin fuga.
# v3: igual que v2 pero con el Padrón hasta mar-2026 (más historia, ~13 SSCO menos).
VERSION_CORTES = {
    "v1": ("202506", "2025-06-30"),
    "v2": ("202512", "2025-12-31"),
    "v3": ("202603", "2026-03-31"),
}


def mes_de_version(version: str) -> str:
    try:
        return VERSION_CORTES[version][0]
    except KeyError:
        raise ValueError(
            f"DATASET_VERSION desconocida: {version!r}; válidas: {sorted(VERSION_CORTES)}"
        ) from None


def fecha_de_version(version: str) -> str:
    mes_de_version(version)  # valida la versión
    return VERSION_CORTES[version][1]


def cortes_inferencia(meses_padron) -> list[tuple[str, str]]:
    """Meses del Padrón (yyyymm) posteriores al último corte de entrenamiento, como
    [(mes, último día del mes)]. Se construyen en gold para puntuarlos; ninguna versión
    de entrenamiento los usa.
    """
    ultimo = max(mes for mes, _ in VERSION_CORTES.values())
    return [
        (m, f"{m[:4]}-{m[4:]}-{calendar.monthrange(int(m[:4]), int(m[4:]))[1]:02d}")
        for m in sorted({str(m) for m in meses_padron})
        if m > ultimo
    ]


def parse_cortes(valor: str | None = None) -> list[tuple[str, str]]:
    """Lee GOLD_CORTES ("202506:2025-06-30,202512:2025-12-31") como [(mes, fecha)].

    Vacío, ausente o "todas": todas las versiones de VERSION_CORTES. El orquestador
    manda "todas" porque EMR no acepta bien una variable de entorno vacía.
    """
    if valor is None:
        valor = os.environ.get("GOLD_CORTES", "")
    if not valor.strip() or valor.strip().lower() == "todas":
        return list(VERSION_CORTES.values())

    cortes = []
    for par in valor.split(","):
        mes, _, fecha = par.strip().partition(":")
        if not (len(mes) == 6 and mes.isdigit() and 1 <= int(mes[4:]) <= 12):
            raise ValueError(f"Mes de corte inválido (esperado yyyymm): {par!r}")
        try:
            date.fromisoformat(fecha)
        except ValueError:
            raise ValueError(
                f"Fecha de corte inválida (esperado yyyy-mm-dd): {par!r}"
            ) from None
        cortes.append((mes, fecha))
    return cortes


def cortes_solo_inferencia(pending: str) -> str:
    """GOLD_CORTES con solo los meses nuevos del Padrón, o "" si gold debe recalcularse entero.

    Aplica cuando lo único pendiente en silver (PENDING_PERIODS: "padron_ruc=2026-04 ...")
    son meses del Padrón posteriores al último corte de entrenamiento: esos cortes no
    cambian y gold conserva los ya publicados.
    """
    fuentes = dict(t.partition("=")[::2] for t in pending.replace(";", " ").split())
    if set(fuentes) != {"padron_ruc"} or fuentes["padron_ruc"] == "FULL":
        return ""
    meses = {p.replace("-", "") for p in fuentes["padron_ruc"].split(",") if p}
    cortes = cortes_inferencia(meses)
    if not cortes or len(cortes) != len(meses):
        return ""
    return ",".join(f"{mes}:{fecha}" for mes, fecha in cortes)


if __name__ == "__main__":
    print(cortes_solo_inferencia(sys.argv[1] if len(sys.argv) > 1 else ""))
