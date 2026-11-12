"""Análisis exploratorio (subsección 4.1): recalcula cada cifra citada en el informe.

Escribe las tablas de evidencia docs/evidencias/seccion4_*.csv y una tabla de
control (seccion4_cifras_informe.csv) que compara cada cifra calculada con la
que aparece en el texto. Se detiene con error si el cuadre con la sección 3 falla.

Uso: .venv/bin/python -m analisis.eda
"""
from __future__ import annotations

import sys

import numpy as np
import pandas as pd

from analisis.comun import cargar_items_mpt, cargar_nacional, guardar


def main() -> None:
    nac = cargar_nacional()
    items = cargar_items_mpt()
    mpt = nac[nac["es_mpt"]]

    # Tabla 4.1: cuadre con las cifras del pipeline (sección 3)
    cuadre = pd.DataFrame([
        ("Órdenes de todas las entidades", 511_782, len(nac)),
        ("Órdenes de la MPT", 1_231, len(mpt)),
        ("Acuerdos marco distintos", 30, nac["acuerdo_marco"].nunique()),
        ("Órdenes por compra ordinaria", 475_630, int((nac["tipo_procedimiento"] == "COMPRA ORDINARIA").sum())),
        ("Órdenes por gran compra", 36_152, int((nac["tipo_procedimiento"] == "GRAN COMPRA").sum())),
        ("Ítems de órdenes MPT (PDF)", 5_361, len(items)),
        ("Órdenes resueltas o nulas (todas)", 340, int(nac["flag_estado_adverso"].sum())),
        ("Órdenes resueltas o nulas de la MPT", 0, int(mpt["flag_estado_adverso"].sum())),
    ], columns=["medida", "cifra_seccion3", "cifra_obtenida"])
    cuadre["coincide"] = cuadre["cifra_seccion3"] == cuadre["cifra_obtenida"]
    guardar(cuadre, "seccion4_cuadre.csv")
    if not cuadre["coincide"].all():
        print(cuadre.to_string(index=False))
        sys.exit("El cuadre con la sección 3 falla: no se generan resultados.")

    c = []  # (cifra del informe, valor del texto, valor calculado)
    t = nac["total_double"]
    c += [("Monto mínimo", 0.05, t.min()), ("Monto máximo", 44_580_302.67, t.max()),
          ("Monto mediano", 2_690.40, t.median()), ("Monto medio", 16_644.84, t.mean()),
          ("% aceptada", 80.9, 100 * (nac["estado_orden"] == "ACEPTADA").mean()),
          ("% pagada", 19.0, 100 * (nac["estado_orden"] == "PAGADA").mean())]

    # Familias (Figura 4.1)
    fam = nac.groupby(["acuerdo_marco", "tipo_procedimiento"])["total_double"].agg(
        n="size", p5=lambda s: s.quantile(.05), p25=lambda s: s.quantile(.25), mediana="median",
        p75=lambda s: s.quantile(.75), p95=lambda s: s.quantile(.95)).reset_index()
    guardar(fam, "seccion4_familias.csv")
    chicas = fam[fam["n"] < 100]
    c += [("Familias", 58, len(fam)), ("Familias con < 100 órdenes", 19, len(chicas)),
          ("Órdenes en familias chicas", 414, chicas["n"].sum())]
    for tp, lo, hi in [("COMPRA ORDINARIA", 1_083, 15_458), ("GRAN COMPRA", 2_999, 125_630)]:
        f = fam[(fam["tipo_procedimiento"] == tp) & (fam["n"] >= 100)]
        c += [(f"Mediana mínima {tp}", lo, f["mediana"].min()), (f"Mediana máxima {tp}", hi, f["mediana"].max())]

    # Serie mensual (Figura 4.2)
    mens = nac.groupby(["anio", "mes"]).size().rename("ordenes_pais").to_frame()
    mens["ordenes_mpt"] = mpt.groupby(["anio", "mes"]).size()
    mens = mens.fillna(0).astype(int).reset_index()
    guardar(mens, "seccion4_mensual.csv")
    anual = nac.groupby("anio").size().rename("ordenes_pais").to_frame()
    anual["ordenes_mpt"] = mpt.groupby("anio").size()
    guardar(anual.reset_index(), "seccion4_anual.csv")
    m_hist = mens[mens["anio"] < 2026]
    c += [("Mediana mensual país", 9_297, mens["ordenes_pais"].median()),
          ("Enero promedio 2022-2025", 829, m_hist[m_hist["mes"] == 1]["ordenes_pais"].mean()),
          ("Marzo promedio 2022-2025", 12_804, m_hist[m_hist["mes"] == 3]["ordenes_pais"].mean()),
          ("Enero 2026", 459, mens[(mens["anio"] == 2026) & (mens["mes"] == 1)]["ordenes_pais"].iloc[0]),
          ("Órdenes país 2022", 137_373, anual.loc[2022, "ordenes_pais"]),
          ("Órdenes país 2025", 91_110, anual.loc[2025, "ordenes_pais"]),
          ("Órdenes MPT 2023", 126, anual.loc[2023, "ordenes_mpt"]),
          ("Órdenes MPT 2025", 376, anual.loc[2025, "ordenes_mpt"]),
          ("Órdenes MPT 2026", 212, anual.loc[2026, "ordenes_mpt"]),
          ("Mediana mensual MPT", 23, mens["ordenes_mpt"].median()),
          ("Meses MPT sin órdenes", 8, int((mens["ordenes_mpt"] == 0).sum()))]

    # Gasto de la MPT por catálogo (Figura 4.3)
    g = mpt.groupby("acuerdo_marco").agg(monto=("total_double", "sum"), ordenes=("orden_electronica", "size"))
    g = g.sort_values("monto", ascending=False)
    g["pct_monto"] = 100 * g["monto"] / g["monto"].sum()
    g["pct_ordenes"] = 100 * g["ordenes"] / g["ordenes"].sum()
    guardar(g.reset_index(), "seccion4_top_acuerdos_mpt.csv")
    imp = g.loc[g.index.str.startswith("IMPRESORAS")].iloc[0]
    c += [("Gasto total MPT", 17_636_889.10, mpt["total_double"].sum()),
          ("Acuerdos marco usados por la MPT", 15, len(g)),
          ("% del 1.er catálogo", 29.6, g["pct_monto"].iloc[0]),
          ("% de los 3 primeros", 66.4, g["pct_monto"].iloc[:3].sum()),
          ("% de los 5 primeros", 86.2, g["pct_monto"].iloc[:5].sum()),
          ("Órdenes de impresoras", 393, imp["ordenes"]), ("% monto impresoras", 14.5, imp["pct_monto"]),
          ("% gran compra MPT", 3.4, 100 * (mpt["tipo_procedimiento"] == "GRAN COMPRA").mean())]

    # MPT frente al resto del país (Figura 4.4)
    co = nac[nac["tipo_procedimiento"] == "COMPRA ORDINARIA"]
    comp = (co.groupby(["acuerdo_marco", "es_mpt"])["total_double"].agg(["median", "size"])
              .unstack("es_mpt"))
    comp.columns = ["mediana_resto", "mediana_mpt", "n_resto", "n_mpt"]
    comp = comp[comp["n_mpt"] >= 10].copy()
    comp["veces"] = comp["mediana_mpt"] / comp["mediana_resto"]
    guardar(comp.reset_index().sort_values("veces"), "seccion4_mpt_vs_nacional.csv")
    sobre = comp[comp["veces"] > 1.1]
    c += [("Catálogos CO con ≥10 órdenes MPT", 8, len(comp)), ("Catálogos con mediana MPT mayor", 7, len(sobre)),
          ("Veces mínima", 1.52, sobre["veces"].min()), ("Veces máxima", 3.18, sobre["veces"].max())]

    # Precio unitario por producto (Figura 4.5)
    it = items.merge(mpt[["orden_electronica", "fecha_formalizacion"]], on="orden_electronica")
    # Un código es ambiguo si agrupa productos genéricos distintos (bolígrafo, engrapador...)
    amb = it.groupby("codigo_unico")["producto"].nunique()
    amb = amb[amb > 1]
    guardar(amb.rename("productos_distintos").reset_index(), "seccion4_codigo_unico_ambiguo.csv")
    por_prod = it.groupby("descripcion").agg(ordenes=("orden_electronica", "nunique"),
                                             pu_min=("precio_unitario_sin_igv", "min"),
                                             pu_max=("precio_unitario_sin_igv", "max"),
                                             pu_mediana=("precio_unitario_sin_igv", "median"))
    por_prod["razon_max_min"] = por_prod["pu_max"] / por_prod["pu_min"]
    guardar(por_prod.reset_index(), "seccion4_precio_unitario_producto.csv")
    tres = por_prod[por_prod["ordenes"] >= 3]
    c += [("Códigos únicos ambiguos", 22, len(amb)),
          ("Ítems en códigos ambiguos", 296, int(it["codigo_unico"].isin(amb.index).sum())),
          ("Productos (ficha completa)", 1_820, len(por_prod)),
          ("Productos en una sola orden", 1_101, int((por_prod["ordenes"] == 1).sum())),
          ("Productos en ≥3 órdenes", 442, len(tres)),
          ("Mediana razón máx/mín", 1.28, tres["razon_max_min"].median()),
          ("Productos con máx ≥ 2× mín", 57, int((tres["razon_max_min"] >= 2).sum()))]

    cifras = pd.DataFrame(c, columns=["cifra", "valor_informe", "valor_calculado"])
    cifras["valor_calculado"] = cifras["valor_calculado"].astype(float).round(2)
    tol = np.maximum(0.51 * (cifras["valor_informe"] % 1 == 0) + 0.051, 0.0005 * cifras["valor_informe"].abs())
    cifras["coincide"] = (cifras["valor_informe"] - cifras["valor_calculado"]).abs() <= tol
    guardar(cifras, "seccion4_cifras_informe.csv")
    pd.set_option("display.width", 200)
    print(cifras.to_string(index=False))
    print(f"\n{int(cifras['coincide'].sum())} de {len(cifras)} cifras coinciden con el informe")


if __name__ == "__main__":
    main()
