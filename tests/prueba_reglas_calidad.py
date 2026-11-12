"""Prueba de las reglas de calidad con registros defectuosos conocidos (sección 3.4).

Sobre los 511 782 registros reales la cuarentena quedó vacía. Eso puede
significar que los datos son buenos o que las reglas no atrapan nada. Esta
prueba lo distingue: construye un CSV con el mismo formato de la fuente (una
fila real tomada del archivo 2026-09 y copias con UN defecto cada una), lo
pasa por el MISMO job de limpieza (src/limpieza/fuente1_limpieza.ejecutar) y
comprueba que cada fila termina rechazada o marcada exactamente por la regla
esperada. Los datos de prueba viven en una carpeta temporal y se borran.

Uso: .venv/bin/python -m tests.prueba_reglas_calidad
"""
from __future__ import annotations

import csv
import logging
import shutil
import tempfile
from pathlib import Path

from pyspark.sql import functions as F

from src.config import REPO_ROOT, load_config, zone_path
from src.limpieza.fuente1_limpieza import COLUMNAS, ejecutar
from src.spark_session import get_spark

CABECERA = [c for c, _ in COLUMNAS]
IDX = {n: i for i, (_, n) in enumerate(COLUMNAS)}

# (id de prueba, regla esperada, función que introduce el defecto en la fila base)
CASOS = [
    ("T00", "ninguna", lambda f: f),
    ("T01", "R01_registro_bien_formado", lambda f: f + ["columna_sobrante"]),
    ("T02", "R02_orden_presente", lambda f: _set(f, "orden_electronica", "")),
    ("T03", "R03_orden_unica", lambda f: _set(f, "fecha_proceso", "2026-09-15 08:00:00")),  # misma orden que T00, corte anterior
    ("T04", "R04_ruc_entidad_valido", lambda f: _set(f, "ruc_entidad", "2017721704")),
    ("T05", "R05_ruc_proveedor_valido", lambda f: _set(f, "ruc_proveedor", "20ABC367122")),
    ("T06", "R06_fecha_formalizacion_valida", lambda f: _set(f, "fecha_formalizacion", "2026-13-45 99:00:00")),
    ("T07", "R07_montos_numericos", lambda f: _set(f, "sub_total", "dos mil")),
    ("T08", "R08_total_positivo", lambda f: _montos(f, "0.00", "0.00", "0.00")),
    ("T09", "R09_total_cuadra", lambda f: _montos(f, "2009.61", "361.73", "2500.00")),
    ("T10", "R10_tipo_procedimiento_dominio", lambda f: _set(f, "tipo_procedimiento", "Subasta inversa")),
    ("T11", "R11_acuerdo_marco_presente", lambda f: _set(f, "acuerdo_marco_original", "")),
    ("T12", "A01_estado_dominio", lambda f: _set(f, "estado_orden", "EN EVALUACION")),
    ("T13", "A02_tasa_igv_coherente", lambda f: _montos(f, "2009.61", "200.96", "2210.57")),
    ("T14", "A03_total_minimo", lambda f: _montos(f, "0.42", "0.08", "0.50")),
    ("T15", "A04_ultimo_estado_posterior", lambda f: _set(f, "fecha_ultimo_estado", "2026-09-01 10:00:00")),
    ("T16", "A05_estado_antes_del_corte", lambda f: _set(f, "fecha_ultimo_estado", "2026-10-20 10:00:00")),
    ("T17", "A06_mes_coincide_archivo", lambda f: _fechas(f, "2026-08-30 10:00:00")),
]


def _set(f, campo, valor):
    f = list(f)
    f[IDX[campo]] = valor
    return f


def _montos(f, sub, igv, total):
    return _set(_set(_set(f, "sub_total", sub), "igv", igv), "total", total)


def _fechas(f, fecha):
    return _set(_set(f, "fecha_formalizacion", fecha), "fecha_ultimo_estado", fecha)


def fila_base() -> list[str]:
    """Primera orden del archivo real 2026-09 cuyo proveedor es persona jurídica (RUC 20)."""
    ruta = REPO_ROOT / "datalake" / "raw" / "ordenes_compra" / "anio=2026" / "mes=09" / "ReportePCBienes202609.csv"
    with open(ruta, encoding="cp1252", newline="") as fh:
        lector = csv.reader(fh, delimiter=";")
        next(lector)
        for f in lector:
            if f[IDX["ruc_proveedor"]].startswith("20") and f[IDX["estado_orden"]] == "ACEPTADA":
                return f
    raise RuntimeError("No se encontró una fila base")


def main() -> None:
    cfg = load_config()
    base = fila_base()
    tmp = Path(tempfile.mkdtemp(prefix="prueba_reglas_"))
    try:
        raw = tmp / "raw"
        carpeta = raw / "anio=2026" / "mes=09"
        carpeta.mkdir(parents=True)
        nombre = "PruebaReglas202609.csv"
        filas = []
        for cid, _, defecto in CASOS:
            f = defecto(base)
            if cid != "T03":  # T03 repite a propósito la orden de T00
                f = _set(f, "orden_electronica", f"{base[IDX['orden_electronica']]}-{cid}") if cid != "T02" else f
                if cid == "T01":
                    f[IDX["orden_electronica"]] = f"{base[IDX['orden_electronica']]}-{cid}"
            else:
                f = _set(f, "orden_electronica", f"{base[IDX['orden_electronica']]}-T00")
            filas.append(f)
        with open(carpeta / nombre, "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh, delimiter=";", quoting=csv.QUOTE_MINIMAL)
            w.writerow(CABECERA)
            w.writerows(filas)
        with open(raw / "_manifiesto.csv", "w", encoding="utf-8", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["anio", "mes", "nombre_archivo", "codificacion"])
            w.writerow(["2026", "09", nombre, "utf-8"])

        spark = get_spark(cfg, "prueba-reglas")
        log = logging.getLogger("prueba_reglas")
        try:
            ejecutar(spark, cfg, raw, str(tmp / "processed"), str(tmp / "cuarentena"), None, log)
            proc = spark.read.parquet(str(tmp / "processed")).select("orden_electronica", "alertas_calidad")
            cuar = spark.read.parquet(str(tmp / "cuarentena")).select("orden_electronica", "motivos_rechazo",
                                                                     "_corrupt_record")
            validas = {r["orden_electronica"]: list(r["alertas_calidad"]) for r in proc.collect()}
            rechazos = [(r["orden_electronica"], list(r["motivos_rechazo"]), r["_corrupt_record"]) for r in cuar.collect()]
        finally:
            spark.stop()

        oc = base[IDX["orden_electronica"]]
        salida = []
        for cid, esperada, _ in CASOS:
            if cid == "T02":
                obt = [m for o, m, _ in rechazos if o is None]
                destino, reglas = ("cuarentena", obt[0]) if obt else ("no encontrado", [])
            elif cid in ("T00", "T03"):
                clave = f"{oc}-T00"
                en_cuar = [m for o, m, _ in rechazos if o == clave]
                if cid == "T00":
                    destino, reglas = ("válido", validas.get(clave, [])) if clave in validas else ("no encontrado", [])
                else:
                    destino, reglas = ("cuarentena", en_cuar[0]) if en_cuar else ("no encontrado", [])
            else:
                clave = f"{oc}-{cid}"
                en_cuar = [m for o, m, c in rechazos if o == clave or (c and clave in c)]
                if en_cuar:
                    destino, reglas = "cuarentena", en_cuar[0]
                elif clave in validas:
                    destino, reglas = "válido con alerta" if validas[clave] else "válido", validas[clave]
                else:
                    destino, reglas = "no encontrado", []
            ok = (esperada == "ninguna" and destino == "válido") or (esperada in reglas)
            salida.append({"prueba": cid, "regla_esperada": esperada, "destino": destino,
                           "reglas_disparadas": "|".join(reglas) or "ninguna", "resultado": "OK" if ok else "FALLA"})
        ruta = REPO_ROOT / "docs" / "evidencias" / "prueba_reglas_calidad.csv"
        with open(ruta, "w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(salida[0]))
            w.writeheader()
            w.writerows(salida)
        for s in salida:
            print(s)
        print(f"{sum(s['resultado'] == 'OK' for s in salida)} de {len(salida)} pruebas OK -> {ruta}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
