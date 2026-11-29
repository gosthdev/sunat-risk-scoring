"""Módulo de explicabilidad analítica para modelos de scoring SSCO en MLlib (Tarea A6).

Provee:
- Coeficientes de Regresión Logística (impacto positivo/negativo en escala comparable).
- Reglas legibles del Árbol de Decisión (toDebugString con nombres de variables).
- Importancias de variables (featureImportances) de DT, RF y GBT.
"""

from __future__ import annotations

import re
from typing import Any

import pandas as pd


def nombres_features(campo: Any) -> list[str]:
    """Nombres de cada posición del vector de features desde su metadata `ml_attr`.

    `campo` es el StructField de la columna producida por VectorAssembler.
    """
    attrs = campo.metadata.get("ml_attr", {}).get("attrs", {})
    pares = [
        (a["idx"], a.get("name", f"f{a['idx']}"))
        for grupo in attrs.values()
        for a in grupo
    ]
    n = campo.metadata.get("ml_attr", {}).get("num_attrs", len(pares))
    nombres = [f"f{i}" for i in range(n)]
    for idx, nombre in pares:
        nombres[idx] = str(nombre)
    return nombres


def extraer_coeficientes_lr(modelo: Any, feature_names: list[str]) -> pd.DataFrame:
    """Coeficientes de la Regresión Logística ordenados por su magnitud absoluta."""
    coefs = modelo.coefficients.toArray()
    df = pd.DataFrame({"feature": feature_names[: len(coefs)], "coeficiente": coefs})
    df["impacto"] = df["coeficiente"].apply(
        lambda x: "Aumenta Riesgo SSCO" if x > 0 else "Disminuye Riesgo SSCO"
    )
    df["abs_coef"] = df["coeficiente"].abs()
    return df.sort_values(by="abs_coef", ascending=False).reset_index(drop=True)


def extraer_reglas_dt(modelo: Any, feature_names: list[str], max_depth: int = 5) -> str:
    """Reglas del árbol hasta `max_depth` niveles, con el nombre de cada variable."""
    texto = re.sub(
        r"feature (\d+)",
        lambda m: (
            feature_names[int(m.group(1))]
            if int(m.group(1)) < len(feature_names)
            else m.group(0)
        ),
        modelo.toDebugString,
    )
    lineas = texto.splitlines()
    # La cabecera no tiene sangría; cada nivel del árbol agrega un espacio a los 2 iniciales.
    return "\n".join(
        ln for ln in lineas if len(ln) - len(ln.lstrip(" ")) <= 1 + max_depth
    )


def extraer_importancias(modelo: Any, feature_names: list[str]) -> pd.DataFrame:
    """Importancias (featureImportances) de DT, RF o GBT, de mayor a menor."""
    imp = modelo.featureImportances.toArray()
    df = pd.DataFrame({"feature": feature_names[: len(imp)], "importancia": imp})
    return df.sort_values(by="importancia", ascending=False).reset_index(drop=True)
