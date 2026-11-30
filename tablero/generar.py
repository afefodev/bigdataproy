"""Genera el tablero web de PrecioJusto (capa 7: visualización).

Lee las tablas tablero_* de la zona de consumo (sin datos personales) y escribe
una página autocontenida (HTML + datos en JSON) que se publica en S3 detrás de
CloudFront. El pipeline la regenera en cada corrida mensual, así que no hay un
servidor que mantener ni consultas en vivo que pagar.

  python -m tablero.generar [--salida docs/tablero]
"""
from __future__ import annotations

import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

RAIZ = Path(__file__).resolve().parent.parent
CONSUMO = RAIZ / "datalake" / "consumo"
PLANTILLA = Path(__file__).resolve().parent / "plantilla.html"


def limpio(v):
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    return v


def registros(df: pd.DataFrame) -> list[dict]:
    return [{k: limpio(v) for k, v in r.items()} for r in df.to_dict(orient="records")]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--salida", default=str(RAIZ / "docs" / "tablero"))
    a = ap.parse_args()

    ordenes = pd.read_parquet(CONSUMO / "tablero_ordenes_mpt")
    ordenes = ordenes[["orden_electronica", "fecha_formalizacion_dia", "anio", "acuerdo_marco", "tipo_procedimiento",
                       "total_double", "veces_mediana", "n_items", "items_con_ref", "items_alerta_precio",
                       "indice_precio", "clasificacion_v2"]].copy()
    ordenes["total_double"] = ordenes["total_double"].round(2)
    ordenes["veces_mediana"] = ordenes["veces_mediana"].round(2)
    ordenes["indice_precio"] = ordenes["indice_precio"].round(3)
    items = pd.read_parquet(CONSUMO / "tablero_alertas_precio")
    items = items[["orden_electronica", "descripcion", "cantidad", "precio_unitario_sin_igv", "ref_mpt", "n_ref_mpt",
                   "ref_nac", "razon"]].round({"razon": 2, "ref_mpt": 2, "ref_nac": 2})
    datos = {
        "generado_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "corte": str(ordenes["fecha_formalizacion_dia"].max()),
        "ordenes": registros(ordenes.sort_values("fecha_formalizacion_dia")),
        "items": registros(items),
        "linea_base": registros(pd.read_parquet(CONSUMO / "tablero_linea_base")),
        "mensual": registros(pd.read_parquet(CONSUMO / "tablero_mensual").sort_values(["anio", "mes"])),
    }
    html = PLANTILLA.read_text(encoding="utf-8").replace(
        "/*__DATOS__*/null", json.dumps(datos, ensure_ascii=False, separators=(",", ":")))
    salida = Path(a.salida)
    salida.mkdir(parents=True, exist_ok=True)
    (salida / "index.html").write_text(html, encoding="utf-8")
    print(f"tablero: {len(datos['ordenes'])} órdenes, {len(datos['items'])} ítems con alerta -> {salida / 'index.html'}")


if __name__ == "__main__":
    main()
