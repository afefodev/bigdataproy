"""Utilidades compartidas por los análisis de la sección 4.

Todo se lee de la capa de consumo (datalake/consumo/), la única sin datos
personales. Las evidencias se escriben en docs/evidencias/ con el prefijo
seccion4_ y las figuras en docs/figuras/.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

RAIZ = Path(__file__).resolve().parents[1]
CONSUMO = RAIZ / "datalake" / "consumo"
EVIDENCIAS = RAIZ / "docs" / "evidencias"
FIGURAS = RAIZ / "docs" / "figuras"

# Parámetros del modelo base (Tabla 4.2): se fijaron antes de ver resultados.
MIN_ORDENES_REFERENCIA = 100
UMBRAL_Z = 3.5
K_MAD = 1.4826  # hace la MAD comparable con la desviación estándar de una normal
ANIO_PRUEBA = 2026


def cargar_nacional() -> pd.DataFrame:
    df = pd.read_parquet(CONSUMO / "ordenes_nacional")
    df["anio"] = df["anio"].astype(int)
    df["familia"] = df["acuerdo_marco"] + " | " + df["tipo_procedimiento"]
    df["periodo"] = df["anio"] * 100 + df["mes"]
    return df


def cargar_items_mpt() -> pd.DataFrame:
    return pd.read_parquet(CONSUMO / "items_orden_mpt")


def cargar_mpt_integradas() -> pd.DataFrame:
    return pd.read_parquet(CONSUMO / "ordenes_mpt_integradas")


def mad(x: pd.Series) -> float:
    x = x.to_numpy()
    return float(np.median(np.abs(x - np.median(x))))


def referencia(df: pd.DataFrame, columna: str = "log10_total",
               clave: str = "familia", minimo: int = MIN_ORDENES_REFERENCIA) -> pd.DataFrame:
    """Mediana, MAD y n por familia; descarta familias con menos de `minimo` órdenes."""
    g = df.groupby(clave)[columna]
    ref = pd.DataFrame({"mediana": g.median(), "mad": g.apply(mad), "n": g.size()})
    return ref[(ref["n"] >= minimo) & (ref["mad"] > 0)]


def puntuar(df: pd.DataFrame, ref: pd.DataFrame, columna: str = "log10_total",
            clave: str = "familia") -> pd.Series:
    r = ref.reindex(df[clave])
    z = (df[columna].to_numpy() - r["mediana"].to_numpy()) / (K_MAD * r["mad"].to_numpy())
    return pd.Series(z, index=df.index)


def puntaje_meses_anteriores(nac: pd.DataFrame, objetivo: pd.DataFrame,
                             columna: str = "log10_total") -> pd.DataFrame:
    """Puntúa cada orden de `objetivo` solo con órdenes de su familia de meses
    anteriores (como funcionaría en operación: la referencia se recalcula cada mes)."""
    salida = []
    for periodo, grupo in objetivo.groupby("periodo"):
        ref = referencia(nac[nac["periodo"] < periodo], columna)
        z = puntuar(grupo, ref, columna)
        r = ref.reindex(grupo["familia"])
        salida.append(pd.DataFrame({
            "z": z.to_numpy(),
            "mediana_familia_log10": r["mediana"].to_numpy(),
            "n_referencia": r["n"].to_numpy(),
        }, index=grupo.index))
    return pd.concat(salida).reindex(objetivo.index)


def guardar(df: pd.DataFrame, nombre: str) -> Path:
    EVIDENCIAS.mkdir(parents=True, exist_ok=True)
    ruta = EVIDENCIAS / nombre
    df.to_csv(ruta, index=False)
    return ruta
