"""Compara una reproducción desde un clon limpio con los resultados del informe (sección 3.9).

Uso: .venv/bin/python -m tests.comparar_reproduccion RUTA_DEL_CLON
Escribe docs/evidencias/reproduccion_clon_limpio.csv en ESTE repositorio.
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

import pandas as pd

from src.config import REPO_ROOT

ORIG = REPO_ROOT


def manifiesto(raiz: Path, rel: str, clave: str) -> dict[str, str]:
    p = raiz / "datalake" / "raw" / rel / "_manifiesto.csv"
    with open(p, encoding="utf-8") as fh:
        # En ordenes_pdf se comparan las órdenes generadas (las muestras de verificación son aparte)
        return {f.get("tipo_documento", "") + f[clave]: f.get("sha256", "") for f in csv.DictReader(fh)
                if f.get("sha256") and f.get("tipo_documento", "generada") == "generada"}


def comparar_csv(nombre: str, clon: Path, ignorar: tuple[str, ...] = ()) -> tuple[bool, str]:
    a = pd.read_csv(ORIG / "docs" / "evidencias" / nombre)
    b = pd.read_csv(clon / "docs" / "evidencias" / nombre)
    cols = [c for c in a.columns if c not in ignorar]
    if list(a.columns) != list(b.columns) or len(a) != len(b):
        return False, f"forma distinta: {a.shape} frente a {b.shape}"
    a2 = a[cols].reset_index(drop=True)
    b2 = b[cols].reset_index(drop=True)
    num = a2.select_dtypes("number").columns
    otras = [c for c in cols if c not in num]
    ok_num = ((a2[num] - b2[num]).abs() <= 1e-6 + 1e-9 * a2[num].abs()).all().all() if len(num) else True
    ok_txt = (a2[otras].astype(str) == b2[otras].astype(str)).all().all() if otras else True
    return bool(ok_num and ok_txt), f"{len(a)} filas × {len(cols)} columnas comparadas"


def main(clon: Path) -> None:
    filas = []

    def agregar(prueba, resultado, detalle):
        filas.append({"comprobacion": prueba, "resultado": "IDÉNTICO" if resultado is True else
                      ("DISTINTO" if resultado is False else resultado), "detalle": detalle})

    for rel, clave, nombre in [("ordenes_compra", "nombre_archivo", "CSV de la Fuente 1"),
                               ("resoluciones_mpt", "nombre_archivo", "PDF de resoluciones (Fuente 2a)"),
                               ("ordenes_pdf", "orden_electronica", "PDF de órdenes MPT (Fuente 2b)"),
                               ("ordenes_pdf_muestra_nacional", "orden_electronica", "PDF de la muestra nacional")]:
        try:
            a, b = manifiesto(ORIG, rel, clave), manifiesto(clon, rel, clave)
        except FileNotFoundError as e:
            agregar(f"Huellas SHA-256: {nombre}", "SIN DATOS", str(e))
            continue
        comunes = set(a) & set(b)
        iguales = sum(a[k] == b[k] for k in comunes)
        agregar(f"Huellas SHA-256: {nombre}", iguales == len(a) == len(b),
                f"{iguales} de {len(a)} archivos con la misma huella; {len(b)} descargados en el clon")

    for nombre, ignorar in [
        ("calidad_reglas_fuente1.csv", ()),
        ("calidad_completitud_fuente1.csv", ()),
        ("extraccion_ordenes_pdf.csv", ()),
        ("integracion_resumen.csv", ()),
        ("seccion4_cuadre.csv", ()),
        ("seccion4_cifras_informe.csv", ()),
        ("seccion4_modelo_evaluacion.csv", ()),
        ("seccion4_umbral_sensibilidad.csv", ()),
        ("seccion4_alertas_mpt.csv", ()),
        ("linea_base_indicadores.csv", ()),
        ("seccion4_muestra_nacional_pdf.csv", ()),
        ("seccion4_v2_resumen.csv", ()),
        ("seccion4_v2_comparacion_reglas.csv", ()),
        ("seccion4_v2_deteccion_inyectada_item.csv", ()),
        ("seccion4_v2_alertas_precio.csv", ()),
        ("sustitucion_duckdb.csv", ("segundos_consulta",)),
    ]:
        try:
            ok, det = comparar_csv(nombre, clon, ignorar)
        except FileNotFoundError:
            ok, det = "SIN DATOS", "el clon no generó el archivo"
        agregar(f"Evidencia {nombre}", ok, det)

    cif = pd.read_csv(clon / "docs" / "evidencias" / "seccion4_cifras_informe.csv")
    agregar("Cifras de 4.1 recalculadas en el clon frente al texto del informe", bool(cif["coincide"].all()),
            f"{int(cif['coincide'].sum())} de {len(cif)} coinciden")
    a = json.loads((ORIG / "docs" / "evidencias" / "seccion4_resumen_modelo.json").read_text())
    b = json.loads((clon / "docs" / "evidencias" / "seccion4_resumen_modelo.json").read_text())
    agregar("Resumen del modelo base (seccion4_resumen_modelo.json)", a == b, f"{len(a)} métricas comparadas")

    salida = REPO_ROOT / "docs" / "evidencias" / "reproduccion_clon_limpio.csv"
    with open(salida, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["comprobacion", "resultado", "detalle"])
        w.writeheader()
        w.writerows(filas)
    for f in filas:
        print(f"{f['resultado']:10s} {f['comprobacion']}: {f['detalle']}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
