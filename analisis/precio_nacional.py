"""Referencia NACIONAL de precio unitario para las familias con alerta (revisión 4.3).

Problema que resuelve: el CSV nacional solo trae el monto de la orden, así que
el modelo base no distingue "comprar más" de "pagar más". El precio unitario
solo estaba extraído para las 1 231 órdenes de la MPT. Aquí se extrae también
para una MUESTRA ALEATORIA de órdenes de otras entidades de las mismas familias
de las alertas, con el mismo extractor de la sección 3 (src/pdf/extraer_ordenes.py).

Diseño de la muestra (reproducible, semilla fija):
* Familia = acuerdo marco x tipo de procedimiento de cada alerta de la MPT.
* Solo órdenes de OTRAS entidades formalizadas en los 24 meses ANTERIORES al
  mes de la alerta (sin información del futuro).
* Tamaño por familia en MUESTRA (config abajo).

Datos personales: los PDF quedan solo en la zona cruda
(raw/ordenes_pdf_muestra_nacional/); se extraen solo campos de ítem.

Uso: .venv/bin/python -m analisis.precio_nacional
"""
from __future__ import annotations

import random
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds

from src.common.io_utils import get_logger, read_csv_dicts, sha256_file, write_csv_atomic
from src.config import REPO_ROOT, load_config, zone_path
from src.ingesta.fuente2_ordenes_pdf import bajar
from src.pdf.extraer_ordenes import parsear_pdf

SEMILLA = 20261112
MESES_ATRAS = 24
MUESTRA = {  # orden de la MPT con alerta -> tamaño de muestra de su familia
    "OCAM-2026-301127-136-0": 300,  # llantas: muchas medidas distintas, se necesita más
    "OCAM-2024-301127-17-0": 200,   # bebidas no alcohólicas
}
CAMPOS = ["orden_mpt", "orden_electronica", "anio", "mes", "url", "http_status", "content_type",
          "bytes", "sha256", "es_pdf", "ruta_relativa", "error", "fecha_descarga_utc"]


def _parsear(ruta: str):
    try:
        return parsear_pdf(ruta)
    except Exception as e:  # noqa: BLE001 — se registra el fallo, no se oculta
        return [], {"orden_electronica": Path(ruta).stem, "estado_extraccion": f"ERROR:{type(e).__name__}"}


def main() -> None:
    cfg = load_config()
    log = get_logger("analisis.precio_nacional", REPO_ROOT / "logs" / "precio_nacional.log")
    raw = Path(zone_path(cfg, "raw", "ordenes_pdf_muestra_nacional"))
    manifiesto = raw / "_manifiesto.csv"
    previo = {m["orden_electronica"]: m for m in read_csv_dicts(manifiesto)}

    proc = ds.dataset(zone_path(cfg, "processed", "ordenes_compra", "v1"), format="parquet", partitioning="hive")
    cols = ["orden_electronica", "anio", "mes", "acuerdo_marco", "tipo_procedimiento", "es_mpt",
            "url_orden_generada", "total_double"]
    df = proc.to_table(columns=cols).to_pandas()
    df["anio"] = df["anio"].astype(int)
    df["periodo_n"] = df["anio"] * 12 + df["mes"]

    tareas = []
    for orden_mpt, n in MUESTRA.items():
        o = df[df["orden_electronica"] == orden_mpt].iloc[0]
        p = o["periodo_n"]
        marco = df[(~df["es_mpt"]) & (df["acuerdo_marco"] == o["acuerdo_marco"])
                   & (df["tipo_procedimiento"] == o["tipo_procedimiento"])
                   & (df["periodo_n"] < p) & (df["periodo_n"] >= p - MESES_ATRAS)]
        marco = marco.sort_values("orden_electronica")  # orden fijo antes de muestrear
        elegidas = marco.sample(n=min(n, len(marco)), random_state=SEMILLA)
        log.info("%s: marco muestral %d órdenes, muestra %d", orden_mpt, len(marco), len(elegidas))
        tareas += [(orden_mpt, r) for _, r in elegidas.iterrows()]

    filas, t0 = [], time.perf_counter()
    for i, (orden_mpt, r) in enumerate(tareas, 1):
        rel = f"anio={r['anio']}/mes={int(r['mes']):02d}/{r['orden_electronica']}.pdf"
        destino = raw / rel
        if r["orden_electronica"] in previo and previo[r["orden_electronica"]]["es_pdf"] == "True" and destino.exists():
            if sha256_file(destino) != previo[r["orden_electronica"]]["sha256"]:
                raise RuntimeError(f"PDF crudo modificado: {destino}")
            filas.append(previo[r["orden_electronica"]])
            continue
        res = bajar(r["url_orden_generada"], destino, cfg["sources"]["ordenes_pdf"]["pausa_s"])
        filas.append({"orden_mpt": orden_mpt, "orden_electronica": r["orden_electronica"], "anio": r["anio"],
                      "mes": r["mes"], "url": r["url_orden_generada"], **res,
                      "ruta_relativa": rel if res["es_pdf"] else "",
                      "fecha_descarga_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")})
        if i % 50 == 0:
            write_csv_atomic(manifiesto, filas, CAMPOS)
            log.info("%d/%d descargas (%.0f s)", i, len(tareas), time.perf_counter() - t0)
    write_csv_atomic(manifiesto, filas, CAMPOS)

    ok = [f for f in filas if str(f["es_pdf"]) == "True"]
    rutas = [str(raw / f["ruta_relativa"]) for f in ok]
    with ProcessPoolExecutor() as ex:
        resultados = list(ex.map(_parsear, rutas, chunksize=10))
    familia_de = {f["orden_electronica"]: f["orden_mpt"] for f in filas}
    items, cabeceras = [], []
    for its, cab in resultados:
        items += its
        cabeceras.append(cab)
    it = pd.DataFrame(items)
    cb = pd.DataFrame(cabeceras)
    total_csv = df.set_index("orden_electronica")["total_double"]
    cb["total_csv"] = cb["orden_electronica"].map(total_csv)
    cb["cuadra_con_csv"] = (cb["importe_total_pdf"] - cb["total_csv"]).abs() <= 0.05
    it["orden_mpt_referida"] = it["orden_electronica"].map(familia_de)
    destino = Path(zone_path(cfg, "consumo", "items_muestra_nacional"))
    destino.mkdir(parents=True, exist_ok=True)
    it.to_parquet(destino / "items.parquet", index=False)  # sin datos personales: solo ítems

    resumen = []
    for orden_mpt in MUESTRA:
        f = [x for x in filas if x["orden_mpt"] == orden_mpt]
        ords = {x["orden_electronica"] for x in f if str(x["es_pdf"]) == "True"}
        c = cb[cb["orden_electronica"].isin(ords)]
        resumen.append({"orden_mpt": orden_mpt, "muestra": len(f), "pdf_ok": len(ords),
                        "extraccion_ok": int((c["estado_extraccion"] == "OK").sum()),
                        "cuadran_con_csv": int(c["cuadra_con_csv"].sum()),
                        "items": int(it["orden_electronica"].isin(ords).sum())})
    pd.DataFrame(resumen).to_csv(REPO_ROOT / "docs" / "evidencias" / "seccion4_muestra_nacional_pdf.csv", index=False)
    log.info("RESUMEN muestra nacional: %s", resumen)
    print(pd.DataFrame(resumen).to_string(index=False))


if __name__ == "__main__":
    main()
