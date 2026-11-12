"""Revisión del modelo tras la retroalimentación del Hito 1 (subsección 4.3).

Observación recibida: el puntaje compara el MONTO TOTAL de la orden, no el
precio unitario (una orden grande legítima puede dar alerta), y la evaluación
se limita a la tasa de alerta, sin casos irregulares reales ni comparación con
una regla simple. Este script responde con cuatro análisis:

  A. Descomposición precio x cantidad de las órdenes MPT con puntaje alto,
     usando los ítems del PDF y dos referencias de precio unitario: el historial
     de la propia MPT y la muestra nacional (analisis/precio_nacional.py).
  B. Comparación del puntaje con reglas simples sobre los mismos datos.
  C. Prueba de detección con sobrecostos INYECTADOS (perturbación controlada de
     copias de órdenes reales; nunca alimenta el modelo ni el tablero): mide qué
     sobrecosto mínimo detecta cada método, que es lo que la tasa de alerta no dice.
  D. Modelo revisado en dos etapas y muestra ciega para que la Subgerencia
     etiquete (precisión y exhaustividad con datos del negocio).

Uso: .venv/bin/python -m analisis.revision_modelo
"""
from __future__ import annotations

import json
import re

import numpy as np
import pandas as pd

from analisis.comun import (ANIO_PRUEBA, CONSUMO, EVIDENCIAS, UMBRAL_Z, cargar_items_mpt,
                            cargar_nacional, guardar, puntaje_meses_anteriores, puntuar, referencia)

SEMILLA = 20261112
UMBRAL_PRECIO = 2.0        # ítem con precio >= 2 x la mediana de referencia (ya usado en 4.2)
MIN_REF_PRECIO = 3         # compras previas mínimas del mismo producto
BANDA_VOLUMEN = (0.67, 1.5)  # índice de precio "en rango": el monto alto se explica por cantidad
FACTORES = [1.5, 2, 3, 5, 10, 20]


# ----------------------------------------------------------------------------
# Referencias de precio unitario
# ----------------------------------------------------------------------------
RE_MEDIDA = re.compile(
    r"(\d{2,3}/\d{2,3}\s*-?\s*Z?R\s*\d{2}(?:\.\d)?C?"      # 265/70 R16, 175/70R14
    r"|\d{2,3}/\d{2}\s*-\s*\d{2}"                           # 90/90-18
    r"|\d{1,2}\.\d{2}\s*-?\s*R?\s*\d{2}(?:\.\d)?"           # 7.50-16, 12.00 R20, 2.75-18
    r"|\d{3}\s*R\s*\d{2}C?)")                               # 195 R15C
RE_CONTENIDO = re.compile(r"CONT\.?\s*NETO:\s*([\d.,]+\s*(?:ML|L|LT|LITROS?))", re.I)


def clave_comparable(desc: str) -> str | None:
    """Clave para comparar el MISMO tipo de producto entre entidades cuando la
    ficha exacta no coincide: producto genérico + medida (llantas) o contenido (bebidas)."""
    prod = desc.split(" : ")[0].strip().upper()
    m = RE_MEDIDA.search(desc.upper())
    if m and "NEUM" in prod:
        return f"{prod} | {re.sub(r'[\s-]', '', m.group(1))}"
    m = RE_CONTENIDO.search(desc)
    if m:
        return f"{prod} | {re.sub(r'\s', '', m.group(1).upper())}"
    return None


def ficha(desc: str) -> str:
    return re.sub(r"\s+", " ", desc.upper()).strip()


def referencia_mpt(items: pd.DataFrame) -> pd.DataFrame:
    """Para cada ítem MPT: mediana del precio del mismo producto (misma ficha) en
    órdenes de la MPT de fecha ANTERIOR, si hay al menos MIN_REF_PRECIO (criterio de 4.2)."""
    it = items.sort_values("fecha_formalizacion").copy()
    it["ficha"] = it["descripcion"].map(ficha)
    med, n = [], []
    for _, g in it.groupby("ficha", sort=False):
        fechas = g["fecha_formalizacion"].to_numpy()
        precios = g["precio_unitario_sin_igv"].to_numpy()
        for i in range(len(g)):
            prev = precios[fechas < fechas[i]]
            med.append(np.median(prev) if len(prev) >= MIN_REF_PRECIO else np.nan)
            n.append(len(prev))
    # el bucle recorre los grupos en orden; reasignar por índice
    idx = np.concatenate([g.index.to_numpy() for _, g in it.groupby("ficha", sort=False)])
    it.loc[idx, "ref_mpt"] = med
    it.loc[idx, "n_ref_mpt"] = n
    return it


def referencia_nacional(items_mpt: pd.DataFrame) -> pd.DataFrame:
    ruta = CONSUMO / "items_muestra_nacional"
    if not ruta.exists():
        items_mpt["ref_nac"] = np.nan
        items_mpt["n_ref_nac"] = 0
        items_mpt["tipo_ref_nac"] = None
        return items_mpt
    nac = pd.read_parquet(ruta)
    nac = nac[nac["precio_unitario_sin_igv"].notna()].copy()
    nac["ficha"] = nac["descripcion"].map(ficha)
    nac["clave"] = nac["descripcion"].map(clave_comparable)
    por_ficha = nac.groupby("ficha")["precio_unitario_sin_igv"].agg(["median", "size"])
    por_clave = nac.dropna(subset=["clave"]).groupby("clave")["precio_unitario_sin_igv"].agg(["median", "size"])
    items_mpt["clave"] = items_mpt["descripcion"].map(clave_comparable)
    f = por_ficha.reindex(items_mpt["ficha"])
    k = por_clave.reindex(items_mpt["clave"])
    usa_ficha = (f["size"].fillna(0) >= MIN_REF_PRECIO).to_numpy()
    usa_clave = (~usa_ficha) & (k["size"].fillna(0) >= MIN_REF_PRECIO).to_numpy()
    items_mpt["ref_nac"] = np.where(usa_ficha, f["median"], np.where(usa_clave, k["median"], np.nan))
    items_mpt["n_ref_nac"] = np.where(usa_ficha, f["size"], np.where(usa_clave, k["size"], 0))
    items_mpt["tipo_ref_nac"] = np.where(usa_ficha, "misma ficha", np.where(usa_clave, "mismo producto y medida", None))
    return items_mpt


def percentil_meses_anteriores(nac: pd.DataFrame, objetivo: pd.DataFrame, q: float = 0.999) -> pd.Series:
    """Etapa 1 del modelo revisado: monto > percentil 99,9 de su familia, calculado
    solo con órdenes de meses anteriores (familias con >= 100 órdenes)."""
    salida = []
    for periodo, g in objetivo.groupby("periodo"):
        prev = nac[nac["periodo"] < periodo].groupby("familia")["total_double"]
        ref = pd.DataFrame({"n": prev.size(), "p": prev.quantile(q)})
        ref = ref[ref["n"] >= 100].reindex(g["familia"])
        salida.append(pd.Series(g["total_double"].to_numpy() > ref["p"].to_numpy(), index=g.index))
    return pd.concat(salida).reindex(objetivo.index)


# ----------------------------------------------------------------------------
def main() -> None:
    nac = cargar_nacional()
    mpt = nac[nac["es_mpt"]].copy()
    mpt = mpt.join(puntaje_meses_anteriores(nac, mpt))
    mpt["etapa1_p999"] = percentil_meses_anteriores(nac, mpt)
    items = cargar_items_mpt().merge(
        mpt[["orden_electronica", "fecha_formalizacion", "acuerdo_marco", "z"]], on="orden_electronica")
    items = referencia_mpt(items)
    items = referencia_nacional(items)
    items["razon_mpt"] = items["precio_unitario_sin_igv"] / items["ref_mpt"]
    items["razon_nac"] = items["precio_unitario_sin_igv"] / items["ref_nac"]
    items["ref"] = items["ref_mpt"].fillna(items["ref_nac"])
    items["razon"] = items["precio_unitario_sin_igv"] / items["ref"]
    items["alerta_precio"] = (items["razon_mpt"] >= UMBRAL_PRECIO) | (items["razon_nac"] >= UMBRAL_PRECIO)

    # --- A. Descomposición precio x cantidad --------------------------------
    con_ref = items[items["ref"].notna()].copy()
    con_ref["valor_ref"] = con_ref["cantidad"] * con_ref["ref"]
    con_ref["valor_pagado"] = con_ref["cantidad"] * con_ref["precio_unitario_sin_igv"]
    agg = con_ref.groupby("orden_electronica").agg(valor_pagado=("valor_pagado", "sum"),
                                                   valor_ref=("valor_ref", "sum"))
    base_orden = items.groupby("orden_electronica").agg(
        n_items=("nro_item", "size"), unidades=("cantidad", "sum"),
        subtotal_items=("importe_item", "sum"), items_con_ref=("ref", lambda s: int(s.notna().sum())),
        items_alerta_precio=("alerta_precio", "sum"))
    orden = mpt[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco", "tipo_procedimiento",
                 "total_double", "z", "etapa1_p999", "mediana_familia_log10"]].set_index("orden_electronica")
    orden = orden.join(base_orden).join(agg)
    orden["indice_precio"] = orden["valor_pagado"] / orden["valor_ref"]
    orden["cobertura_precio_pct"] = 100 * orden["valor_pagado"] / (orden["subtotal_items"] / 1.18)
    orden["veces_mediana"] = orden["total_double"] / 10 ** orden["mediana_familia_log10"]

    # --- D. Modelo revisado (dos etapas) -------------------------------------
    def clasificar(r) -> str:
        if r["items_alerta_precio"] > 0:
            return "1. Alerta de precio unitario"
        if r["etapa1_p999"]:
            if pd.notna(r["indice_precio"]) and BANDA_VOLUMEN[0] <= r["indice_precio"] <= BANDA_VOLUMEN[1] \
                    and r["cobertura_precio_pct"] >= 50:
                return "3. Monto alto explicado por cantidad (informativo)"
            return "2. Monto atípico sin precio que lo explique (revisar)"
        return "4. Sin alerta"
    orden["clasificacion_v2"] = orden.apply(clasificar, axis=1)
    orden = orden.reset_index()
    guardar(orden.sort_values("z", ascending=False), "seccion4_v2_ordenes_mpt.csv")

    altas = orden[(orden["z"] >= 2.5) | orden["etapa1_p999"]].sort_values("z", ascending=False)
    guardar(altas[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco", "total_double", "z", "etapa1_p999",
                   "veces_mediana", "n_items", "unidades", "items_con_ref", "cobertura_precio_pct",
                   "indice_precio", "items_alerta_precio", "clasificacion_v2"]],
            "seccion4_v2_descomposicion_alertas.csv")
    cols_it = ["orden_electronica", "descripcion", "cantidad", "precio_unitario_sin_igv", "ref_mpt", "n_ref_mpt",
               "ref_nac", "n_ref_nac", "tipo_ref_nac", "razon"]
    guardar(items[items["orden_electronica"].isin(orden.loc[orden["etapa1_p999"], "orden_electronica"])][cols_it],
            "seccion4_v2_items_alertas_base.csv")
    guardar(items[items["alerta_precio"]][cols_it + ["razon_mpt", "razon_nac"]], "seccion4_v2_alertas_precio.csv")
    resumen_v2 = orden["clasificacion_v2"].value_counts().sort_index().rename_axis("clasificacion") \
        .reset_index(name="ordenes")
    resumen_v2["monto"] = resumen_v2["clasificacion"].map(orden.groupby("clasificacion_v2")["total_double"].sum())
    guardar(resumen_v2, "seccion4_v2_resumen.csv")

    # --- B. Comparación con reglas simples (nacional, 2022-2025 -> 2026) ------
    train = nac[nac["anio"] < ANIO_PRUEBA].copy()
    test = nac[nac["anio"] == ANIO_PRUEBA].copy()
    ref = referencia(train)
    fam_ok_tr, fam_ok_te = train["familia"].isin(ref.index), test["familia"].isin(ref.index)
    train, test = train[fam_ok_tr].copy(), test[fam_ok_te].copy()  # mismas órdenes para todos los métodos
    train["z"], test["z"] = puntuar(train, ref), puntuar(test, ref)
    tasa_obj = (train["z"] >= UMBRAL_Z).mean()
    umbral_global = train["total_double"].quantile(1 - tasa_obj)  # regla fija calibrada al mismo presupuesto
    p999 = train.groupby("familia")["total_double"].quantile(0.999)
    med = 10 ** ref["mediana"]
    # Ventana móvil: referencia con los 24 meses previos a la prueba (2024-2025)
    ref_mov = referencia(train[train["anio"] >= ANIO_PRUEBA - 2])
    tasa_r3 = (train["total_double"].to_numpy() > p999.reindex(train["familia"]).to_numpy()).mean()
    umbral_z_r3 = float(train["z"].quantile(1 - tasa_r3))  # mismo presupuesto de alertas que R3

    def reglas(d: pd.DataFrame, total: pd.Series) -> dict[str, pd.Series]:
        lg = np.log10(total)
        r = ref.reindex(d["familia"])
        z = (lg.to_numpy() - r["mediana"].to_numpy()) / (1.4826 * r["mad"].to_numpy())
        rm = ref_mov.reindex(d["familia"])
        zm = (lg.to_numpy() - rm["mediana"].to_numpy()) / (1.4826 * rm["mad"].to_numpy())
        return {
            "R1 Monto fijo (≥ S/ {:,.0f})".format(umbral_global): total >= umbral_global,
            "R2 Monto ≥ 10 × mediana de la familia": total.to_numpy() >= 10 * med.reindex(d["familia"]).to_numpy(),
            "R3 Monto > percentil 99,9 de la familia": total.to_numpy() > p999.reindex(d["familia"]).to_numpy(),
            "M1 Puntaje z robusto ≥ 3,5 (modelo base)": pd.Series(z >= UMBRAL_Z, index=d.index),
            "M2 Puntaje z robusto, ventana 24 meses": pd.Series(zm >= UMBRAL_Z, index=d.index),
            "M3 Puntaje z robusto, umbral con el presupuesto de R3": pd.Series(z >= umbral_z_r3, index=d.index),
        }

    r_tr, r_te = reglas(train, train["total_double"]), reglas(test, test["total_double"])
    # MPT con referencia de meses anteriores para R2/M1 ya calculada; para la tabla se usa
    # el mismo esquema de evaluación (referencia 2022-2025) sobre las órdenes MPT de 2026.
    filas = []
    base_te = np.asarray(r_te["M1 Puntaje z robusto ≥ 3,5 (modelo base)"], dtype=bool)
    for nombre in r_tr:
        a_tr, a_te = np.asarray(r_tr[nombre], dtype=bool), np.asarray(r_te[nombre], dtype=bool)
        inter = (a_te & base_te).sum()
        union = (a_te | base_te).sum()
        filas.append({"metodo": nombre, "tasa_2022_2025_pct": round(100 * a_tr.mean(), 3),
                      "tasa_2026_pct": round(100 * a_te.mean(), 3),
                      "estabilidad": round(a_te.mean() / a_tr.mean(), 2) if a_tr.mean() else np.nan,
                      "alertas_2026": int(a_te.sum()),
                      "coincidencia_con_M1_pct": round(100 * inter / union, 1) if union else np.nan,
                      "familias_con_alerta_2026": int(test.loc[a_te, "familia"].nunique())})
    comp = pd.DataFrame(filas)

    # --- C. Sobrecostos inyectados en 2026 ------------------------------------
    rng = np.random.default_rng(SEMILLA)
    muestra = test.sample(n=2000, random_state=SEMILLA)
    det = []
    for f in FACTORES:
        rr = reglas(muestra, muestra["total_double"] * f)
        fila = {"factor_sobrecosto": f}
        for nombre, a in rr.items():
            fila[nombre] = round(100 * np.asarray(a, dtype=bool).mean(), 1)
        det.append(fila)
    deteccion = pd.DataFrame(det)
    for nombre in deteccion.columns[1:]:
        comp.loc[comp["metodo"] == nombre, "detecta_x5_pct"] = deteccion.loc[deteccion["factor_sobrecosto"] == 5, nombre].iloc[0]
        comp.loc[comp["metodo"] == nombre, "detecta_x10_pct"] = deteccion.loc[deteccion["factor_sobrecosto"] == 10, nombre].iloc[0]
    guardar(comp, "seccion4_v2_comparacion_reglas.csv")
    guardar(deteccion, "seccion4_v2_deteccion_inyectada_monto.csv")

    # C2. Sobrecosto en UN ítem de una orden MPT: ¿lo ve el puntaje de monto o el de precio?
    # Se toman ítems al azar de órdenes puntuadas (con o sin referencia de precio): la
    # regla de precio solo puede actuar si el producto tiene referencia, así que su
    # detección mide también su cobertura.
    tot = mpt.set_index("orden_electronica")
    cand = items[tot.reindex(items["orden_electronica"])["z"].notna().to_numpy()]
    cand = cand.sample(n=min(1000, len(cand)), random_state=SEMILLA)
    t = tot.reindex(cand["orden_electronica"])
    med_log, z0, lg0 = t["mediana_familia_log10"].to_numpy(), t["z"].to_numpy(), np.log10(t["total_double"].to_numpy())
    escala = (lg0 - med_log) / z0  # 1,4826 x MAD de la familia (se recupera del puntaje)
    tiene_ref = cand["ref"].notna().to_numpy()
    det2 = []
    for f in FACTORES:
        extra = (cand["cantidad"] * cand["precio_unitario_sin_igv"] * (f - 1) * 1.18).to_numpy()
        z_nuevo = (np.log10(t["total_double"].to_numpy() + extra) - med_log) / escala
        pu_nuevo = cand["precio_unitario_sin_igv"].to_numpy() * f
        precio = tiene_ref & (pu_nuevo / cand["ref"].to_numpy() >= UMBRAL_PRECIO)
        monto = z_nuevo >= UMBRAL_Z
        det2.append({"factor_sobrecosto_item": f,
                     "detecta_puntaje_monto_pct": round(100 * monto.mean(), 1),
                     "detecta_regla_precio_pct": round(100 * precio.mean(), 1),
                     "detecta_combinado_pct": round(100 * (monto | precio).mean(), 1)})
    deteccion_item = pd.DataFrame(det2)
    deteccion_item.attrs["cobertura_ref_pct"] = round(100 * tiene_ref.mean(), 1)
    guardar(deteccion_item, "seccion4_v2_deteccion_inyectada_item.csv")

    # --- D2. Muestra ciega para etiquetar con la Subgerencia ------------------
    prioritarias = orden[(orden["z"] >= 2.5) | orden["etapa1_p999"] | (orden["items_alerta_precio"] > 0)]
    resto = orden[~orden["orden_electronica"].isin(prioritarias["orden_electronica"]) & orden["z"].notna()]
    control = resto.sample(n=20, random_state=SEMILLA)
    etiq = pd.concat([prioritarias.assign(estrato="alerta o puntaje alto"),
                      control.assign(estrato="control aleatorio")])
    etiq = etiq.sample(frac=1, random_state=SEMILLA)  # mezclada: el revisor no sabe el estrato
    etiq = etiq[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco", "total_double"]].assign(
        resultado_revision="", tipo_hallazgo="", revisado_por="", fecha_revision="", comentario="")
    guardar(etiq, "seccion4_v2_muestra_etiquetado.csv")
    llave = pd.concat([prioritarias.assign(estrato="alerta o puntaje alto"), control.assign(estrato="control aleatorio")])
    guardar(llave[["orden_electronica", "estrato", "z", "clasificacion_v2"]], "seccion4_v2_muestra_etiquetado_llave.csv")

    res = {
        "items_mpt": int(len(items)),
        "items_con_ref_mpt": int(items["ref_mpt"].notna().sum()),
        "items_con_ref_nac": int(items["ref_nac"].notna().sum()),
        "items_con_alguna_ref": int(items["ref"].notna().sum()),
        "items_alerta_precio": int(items["alerta_precio"].sum()),
        "ordenes_alerta_precio": int(items.loc[items["alerta_precio"], "orden_electronica"].nunique()),
        "umbral_regla_fija_soles": round(float(umbral_global), 2),
        "umbral_z_presupuesto_r3": round(umbral_z_r3, 2),
        "cobertura_ref_precio_items_inyectados_pct": deteccion_item.attrs["cobertura_ref_pct"],
        "muestra_etiquetado": int(len(etiq)), "muestra_prioritarias": int(len(prioritarias)),
    }
    (EVIDENCIAS / "seccion4_v2_resumen.json").write_text(json.dumps(res, indent=2, ensure_ascii=False))
    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.max_colwidth", 60)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    print(resumen_v2.to_string(index=False))
    print(altas[["orden_electronica", "acuerdo_marco", "total_double", "z", "etapa1_p999", "n_items", "unidades",
                 "items_con_ref", "cobertura_precio_pct", "indice_precio", "items_alerta_precio",
                 "clasificacion_v2"]].to_string(index=False))
    print(comp.to_string(index=False))
    print(deteccion.to_string(index=False))
    print(deteccion_item.to_string(index=False))


if __name__ == "__main__":
    main()
