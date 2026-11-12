"""Línea base del negocio (subsección 1.4): situación de las compras por Acuerdo
Marco de la MPT ANTES de la herramienta, medida con sus propios registros.

Cada indicador sale de la capa de consumo; los que solo puede dar la entidad
(tiempo de revisión, órdenes observadas por control interno) se dejan
declarados como pendientes en el informe, sin inventar valores.

Uso: .venv/bin/python -m analisis.linea_base
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from analisis.comun import cargar_items_mpt, cargar_nacional, guardar, puntaje_meses_anteriores


def main() -> None:
    nac = cargar_nacional()
    mpt = nac[nac["es_mpt"]].copy()
    items = cargar_items_mpt().merge(mpt[["orden_electronica", "fecha_formalizacion", "anio"]],
                                     on="orden_electronica")

    # Precio del mismo producto (misma ficha) frente a la mediana de compras ANTERIORES de la MPT
    items = items.sort_values("fecha_formalizacion")
    ref = np.full(len(items), np.nan)
    pos = {k: i for i, k in enumerate(items.index)}
    for _, g in items.groupby("descripcion"):
        f, p = g["fecha_formalizacion"].to_numpy(), g["precio_unitario_sin_igv"].to_numpy()
        for j, idx in enumerate(g.index):
            prev = p[f < f[j]]
            if len(prev) >= 3:
                ref[pos[idx]] = np.median(prev)
    items["ref"] = ref
    c = items[items["ref"].notna()].copy()
    c["dif"] = (c["precio_unitario_sin_igv"] - c["ref"]) * c["cantidad"] * 1.18  # con IGV
    sobre = c[c["dif"] > 0]

    puntaje = puntaje_meses_anteriores(nac, mpt)
    anual = mpt.groupby("anio").agg(ordenes=("orden_electronica", "size"), monto=("total_double", "sum"))
    todos = nac.groupby(["anio", "mes"]).size().index  # los 57 meses publicados
    meses = mpt.groupby(["anio", "mes"]).size().reindex(todos, fill_value=0)
    gasto = mpt.groupby("acuerdo_marco")["total_double"].sum().sort_values(ascending=False)

    filas = [
        ("Órdenes por Acuerdo Marco (ene-2022 a sep-2026)", f"{len(mpt):,}", "ordenes_mpt"),
        ("Monto comprado (ene-2022 a sep-2026), S/", f"{mpt['total_double'].sum():,.2f}", "ordenes_mpt"),
        ("Órdenes en 2025 / monto 2025, S/", f"{anual.loc[2025, 'ordenes']:,} / {anual.loc[2025, 'monto']:,.2f}", "ordenes_mpt"),
        ("Órdenes por mes (mediana de 57 meses) / meses sin compras", f"{meses.median():.0f} / {int((meses == 0).sum())}", "ordenes_mpt"),
        ("Participación de los 5 catálogos con más gasto", f"{100 * gasto.iloc[:5].sum() / gasto.sum():.1f} %", "ordenes_mpt"),
        ("Órdenes con monto sobre la mediana nacional de su familia",
         f"{100 * (puntaje['z'] > 0).sum() / len(mpt):.1f} %", "modelo base"),
        ("Ítems con historial propio para comparar precio (≥3 compras previas)",
         f"{len(c):,} de {len(items):,} ({100 * len(c) / len(items):.1f} %)", "items_orden_mpt"),
        ("Ítems pagados por encima de la mediana previa del mismo producto",
         f"{len(sobre):,} ({100 * len(sobre) / len(c):.1f} % de los comparables)", "items_orden_mpt"),
        ("Diferencia pagada sobre la mediana previa (con IGV), S/",
         f"{sobre['dif'].sum():,.2f}", "items_orden_mpt"),
        ("Ítems con precio ≥ 2 veces la mediana previa",
         f"{int((c['precio_unitario_sin_igv'] >= 2 * c['ref']).sum())} en "
         f"{c.loc[c['precio_unitario_sin_igv'] >= 2 * c['ref'], 'orden_electronica'].nunique()} órdenes", "items_orden_mpt"),
        ("Órdenes resueltas o nulas de la MPT", f"{int(mpt['flag_estado_adverso'].sum())}", "ordenes_mpt"),
    ]
    tabla = pd.DataFrame(filas, columns=["indicador", "valor", "tabla_consumo"])
    guardar(tabla, "linea_base_indicadores.csv")
    pd.set_option("display.width", 200)
    print(tabla.to_string(index=False))
    print("\nDiferencia sobre mediana por catálogo (top 5):")
    sobre = sobre.merge(mpt[["orden_electronica", "acuerdo_marco"]], on="orden_electronica")
    print(sobre.groupby("acuerdo_marco")["dif"].sum().sort_values(ascending=False).head().round(2))
    print("monto de los items comparables, S/", round((c["precio_unitario_sin_igv"] * c["cantidad"] * 1.18).sum(), 2))


if __name__ == "__main__":
    main()
