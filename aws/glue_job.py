"""Punto de entrada único de los jobs de AWS Glue (Ruta B, producción).

POR QUÉ un solo script: el pipeline ya está escrito para que cambiar de
almacenamiento sea cambiar `base_path`. Este envoltorio no reimplementa nada:
descarga el mismo código del repositorio (empaquetado en S3), apunta la
configuración a s3://<bucket>/datalake y llama al `main()` del módulo pedido.

Argumentos del job (DefaultArguments en Glue):
  --bucket    bucket del data lake
  --modulo    módulo a ejecutar (src.ingesta.fuente1_ordenes, src.limpieza.fuente1_limpieza,
              src.consumo.construir_consumo, analisis.modelo_mllib)
  --secreto   nombre del secreto con la sal de seudonimización ("-" si el job no la usa)

Al terminar sube a s3://<bucket>/evidencias/<modulo>/<id de corrida>/ las
evidencias (docs/evidencias) y los logs que el módulo escribió.
"""
from __future__ import annotations

import importlib
import json
import os
import shutil
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import yaml
from awsglue.utils import getResolvedOptions

ARGS = getResolvedOptions(sys.argv, ["JOB_NAME", "bucket", "modulo", "secreto"])
BUCKET, MODULO, SECRETO = ARGS["bucket"], ARGS["modulo"], ARGS["secreto"]
RAIZ = Path("/tmp/preciojusto")
LAKE_TMP = Path("/tmp/preciojusto_lake")      # solo para la ingesta (Python puro)
PREFIJO_CRUDO = "datalake/raw/ordenes_compra"
s3 = boto3.client("s3")


def log(msg: str) -> None:
    print(f"[preciojusto] {datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}", flush=True)


def preparar_codigo() -> None:
    """Descarga y descomprime el paquete del repositorio (src/, analisis/, config/)."""
    if RAIZ.exists():
        shutil.rmtree(RAIZ)
    RAIZ.mkdir(parents=True)
    paquete = "/tmp/preciojusto.zip"
    s3.download_file(BUCKET, "codigo/preciojusto.zip", paquete)
    with zipfile.ZipFile(paquete) as z:
        z.extractall(RAIZ)
    # Carpetas que los módulos escriben (en el repo existen; en el paquete no).
    for carpeta in ("docs/evidencias", "docs/figuras", "logs"):
        (RAIZ / carpeta).mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(RAIZ))


def preparar_config(base_path: str) -> None:
    """config.aws.yaml del repo + la ruta real del bucket."""
    cfg = yaml.safe_load((RAIZ / "config" / "config.aws.yaml").read_text(encoding="utf-8"))
    cfg["base_path"] = base_path
    destino = RAIZ / "config" / "config.yaml"
    destino.write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False), encoding="utf-8")
    os.environ["PRECIOJUSTO_CONFIG"] = str(destino)


def cargar_sal() -> None:
    if SECRETO in ("", "-"):
        return
    valor = boto3.client("secretsmanager").get_secret_value(SecretId=SECRETO)["SecretString"]
    os.environ["PRECIOJUSTO_SALT"] = valor.strip()


def sincronizar_bajada(prefijo: str, destino: Path) -> int:
    n = 0
    for pagina in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefijo + "/"):
        for obj in pagina.get("Contents", []):
            local = destino / obj["Key"][len(prefijo) + 1:]
            local.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(BUCKET, obj["Key"], str(local))
            n += 1
    return n


def sincronizar_subida(origen: Path, prefijo: str, desde: float = 0.0) -> int:
    n = 0
    for p in sorted(origen.rglob("*")):
        if p.is_file() and p.stat().st_mtime >= desde:
            s3.upload_file(str(p), BUCKET, f"{prefijo}/{p.relative_to(origen).as_posix()}")
            n += 1
    return n


def main() -> None:
    t0 = time.time()
    preparar_codigo()
    es_ingesta = MODULO.startswith("src.ingesta.")
    if es_ingesta:
        # La ingesta es Python puro (requests + disco): trabaja sobre una copia
        # local de la zona cruda y sube solo lo nuevo. Así conserva su
        # idempotencia: el manifiesto decide qué meses faltan.
        crudo_local = LAKE_TMP / "raw" / "ordenes_compra"
        log(f"zona cruda bajada de S3: {sincronizar_bajada(PREFIJO_CRUDO, crudo_local)} archivos")
        preparar_config(str(LAKE_TMP))
    else:
        preparar_config(f"s3://{BUCKET}/datalake")
    cargar_sal()

    marca = time.time()
    log(f"ejecutando {MODULO}.main()")
    resultado = importlib.import_module(MODULO).main()
    segundos = round(time.time() - t0, 1)
    log(f"resultado: {json.dumps(resultado, default=str, ensure_ascii=False)[:2000]}")

    if es_ingesta:
        log(f"archivos nuevos subidos a la zona cruda: "
            f"{sincronizar_subida(LAKE_TMP / 'raw' / 'ordenes_compra', PREFIJO_CRUDO, desde=marca)}")

    destino = f"evidencias/{MODULO}/{ARGS.get('JOB_RUN_ID') or datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    n = sincronizar_subida(RAIZ / "docs" / "evidencias", destino, desde=marca)
    n += sincronizar_subida(RAIZ / "logs", f"{destino}/logs", desde=marca)
    resumen = {"job": ARGS["JOB_NAME"], "corrida": destino.rsplit('/', 1)[-1], "modulo": MODULO,
               "segundos_totales": segundos, "fin_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
               "resultado": resultado}
    s3.put_object(Bucket=BUCKET, Key=f"{destino}/resumen_glue.json",
                  Body=json.dumps(resumen, default=str, ensure_ascii=False, indent=1).encode("utf-8"))
    log(f"{n + 1} evidencias en s3://{BUCKET}/{destino}/ ({segundos} s)")


main()
