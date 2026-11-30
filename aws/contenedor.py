"""Punto de entrada del contenedor de ECS Fargate (producción, Ruta B).

Corre en la nube las etapas que no caben en Glue porque necesitan Tesseract
(OCR) o pandas sobre la capa de consumo. Trabaja igual que en la laptop: baja de
S3 a ./datalake las zonas que la etapa lee, ejecuta los mismos módulos del
repositorio con `python -m` y sube a S3 lo que escribieron (datos, evidencias y
figuras). El contenedor es desechable: S3 es la única fuente de verdad.

  python -m aws.contenedor fuente2     # PDF y OCR de la Fuente 2, integración y muestra nacional
  python -m aws.contenedor analitica   # modelo base, línea base, modelo revisado y tablero web

Variables de entorno: BUCKET (obligatoria).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
LAGO = RAIZ / "datalake"
BUCKET = os.environ["BUCKET"]

# (módulos en orden, prefijos que se bajan de S3, prefijos que se suben)
MODOS = {
    "fuente2": (
        ["src.ingesta.fuente2_resoluciones", "src.ingesta.fuente2_ordenes_pdf", "src.pdf.extraer_ordenes",
         "src.pdf.extraer_resoluciones", "src.pdf.verificar_digitalizadas", "src.integracion.integrar_fuentes",
         "analisis.precio_nacional"],
        ["raw/resoluciones_mpt", "raw/ordenes_pdf", "raw/ordenes_pdf_muestra_nacional",
         "processed/ordenes_compra/v1", "processed/items_orden_mpt", "processed/ordenes_pdf_cabecera",
         "processed/resoluciones_mpt", "processed/resoluciones_mpt_paginas", "processed/resoluciones_mpt_resumen",
         "processed/ordenes_mpt_integradas", "consumo/items_muestra_nacional"],
        ["raw/resoluciones_mpt", "raw/ordenes_pdf", "raw/ordenes_pdf_muestra_nacional",
         "processed/items_orden_mpt", "processed/ordenes_pdf_cabecera", "processed/resoluciones_mpt",
         "processed/resoluciones_mpt_paginas", "processed/resoluciones_mpt_resumen",
         "processed/ordenes_mpt_integradas", "consumo/items_muestra_nacional"],
    ),
    "analitica": (
        ["analisis.modelo_base", "analisis.linea_base", "analisis.revision_modelo", "analisis.figuras_revision",
         "analisis.eda"],
        ["consumo/ordenes_nacional", "consumo/ordenes_mpt", "consumo/items_orden_mpt",
         "consumo/ordenes_mpt_integradas", "consumo/items_muestra_nacional"],
        ["consumo/tablero_ordenes_mpt", "consumo/tablero_alertas_precio", "consumo/tablero_linea_base",
         "consumo/tablero_mensual"],
    ),
}


def log(msg: str) -> None:
    print(f"[preciojusto] {datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}", flush=True)


def aws_s3(*args: str) -> None:
    subprocess.run(["aws", "s3", *args, "--only-show-errors"], check=True)


def bajar(prefijo: str) -> None:
    destino = LAGO / prefijo
    destino.mkdir(parents=True, exist_ok=True)
    aws_s3("sync", f"s3://{BUCKET}/datalake/{prefijo}/", str(destino), "--exclude", "*_$folder$")


def subir(prefijo: str) -> None:
    origen = LAGO / prefijo
    if origen.exists():
        # --delete: la zona en S3 queda idéntica a lo que la etapa reescribió (escritura atómica).
        aws_s3("sync", str(origen), f"s3://{BUCKET}/datalake/{prefijo}/", "--delete",
               "--exclude", "*.__tmp/*", "--exclude", "*.__old/*", "--exclude", "*.crc")


def publicar_tablero() -> None:
    """Tablas del tablero en la zona de consumo (sin datos personales: ni RUC ni nombres)."""
    import pandas as pd

    evid = RAIZ / "docs" / "evidencias"
    destino = LAGO / "consumo"
    ordenes = pd.read_csv(evid / "seccion4_v2_ordenes_mpt.csv")
    ordenes["anio"] = ordenes["fecha_formalizacion_dia"].str[:4].astype(int)
    tablas = {
        "tablero_ordenes_mpt": ordenes,
        "tablero_alertas_precio": pd.read_csv(evid / "seccion4_v2_alertas_precio.csv"),
        "tablero_linea_base": pd.read_csv(evid / "linea_base_indicadores.csv").astype(str),
        "tablero_mensual": pd.read_csv(evid / "seccion4_mensual.csv"),
    }
    for nombre, df in tablas.items():
        carpeta = destino / nombre
        carpeta.mkdir(parents=True, exist_ok=True)
        for viejo in carpeta.glob("*.parquet"):
            viejo.unlink()
        df.to_parquet(carpeta / "part-0.parquet", index=False)
        log(f"tabla {nombre}: {len(df)} filas")


def main() -> None:
    modo = sys.argv[1]
    modulos, entrada, salida = MODOS[modo]
    t0 = time.time()
    for p in entrada:
        bajar(p)
    log(f"zonas bajadas de S3 en {time.time() - t0:.0f} s")

    marca = time.time()
    resultados = []
    for m in modulos:
        t = time.time()
        log(f"== {m}")
        r = subprocess.run([sys.executable, "-m", m], cwd=RAIZ)
        resultados.append({"modulo": m, "estado": "OK" if r.returncode == 0 else "FALLÓ",
                           "segundos": round(time.time() - t, 1)})
        if r.returncode != 0:
            log(f"{m} falló (código {r.returncode}); se detiene sin subir datos parciales")
            break
    ok = all(r["estado"] == "OK" for r in resultados) and len(resultados) == len(modulos)
    if ok and modo == "analitica":
        publicar_tablero()
        # Tablero web: se regenera desde las tablas de consumo y se publica en s3://<bucket>/web/,
        # que CloudFront sirve por HTTPS.
        web = Path("/tmp/web")
        r = subprocess.run([sys.executable, "-m", "tablero.generar", "--salida", str(web)], cwd=RAIZ)
        ok = r.returncode == 0
        resultados.append({"modulo": "tablero.generar", "estado": "OK" if ok else "FALLÓ", "segundos": 0})

    if ok:
        for p in salida:
            subir(p)
        if modo == "analitica":
            subprocess.run(["aws", "s3", "cp", "/tmp/web/index.html", f"s3://{BUCKET}/web/index.html",
                            "--content-type", "text/html; charset=utf-8", "--cache-control", "max-age=300",
                            "--only-show-errors"], check=True)
            log(f"tablero publicado en s3://{BUCKET}/web/index.html")
    corrida = os.environ.get("CORRIDA") or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    destino = f"s3://{BUCKET}/evidencias/contenedor-{modo}/{corrida}"
    for carpeta, sub in ((RAIZ / "docs" / "evidencias", ""), (RAIZ / "docs" / "figuras", "figuras"),
                         (RAIZ / "logs", "logs")):
        for f in carpeta.rglob("*") if carpeta.exists() else []:
            if f.is_file() and f.stat().st_mtime >= marca:
                aws_s3("cp", str(f), f"{destino}/{sub + '/' if sub else ''}{f.relative_to(carpeta).as_posix()}")
    resumen = {"modo": modo, "corrida": corrida, "ok": ok, "segundos_totales": round(time.time() - t0, 1),
               "etapas": resultados}
    (Path("/tmp") / "resumen.json").write_text(json.dumps(resumen, ensure_ascii=False, indent=1), encoding="utf-8")
    aws_s3("cp", "/tmp/resumen.json", f"{destino}/resumen_contenedor.json")
    log(json.dumps(resumen, ensure_ascii=False))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
