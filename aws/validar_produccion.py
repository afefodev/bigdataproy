"""Evidencias de la corrida en AWS (sección 3.9 del informe).

  AWS_PROFILE=bigdata .venv/bin/python -m aws.validar_produccion [--corrida wr_...]

1. Estado, duración y costo estimado de cada paso de la última corrida del flujo
   de trabajo de Glue            -> docs/evidencias/aws_corrida_glue.csv
2. Indicadores del informe recalculados con Athena sobre la zona de consumo en S3,
   con los bytes escaneados      -> docs/evidencias/aws_athena_indicadores.csv
3. Cifras de Glue frente a las de la corrida local (mismo código, mismos datos)
                                  -> docs/evidencias/aws_comparacion_local_vs_glue.csv
Además descarga las evidencias que escribió cada job a docs/evidencias/aws/.

Usa la CLI de AWS (sin dependencias nuevas). Solo lee: no crea ni borra recursos.
"""
from __future__ import annotations

import argparse
import csv
import json
import subprocess
import time
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
EVID = RAIZ / "docs" / "evidencias"
FLUJO = "preciojusto-mensual"
PRECIO_DPU_HORA = 0.44          # Glue, us-east-1, precio de lista (nov-2026)
PRECIO_ATHENA_TB = 5.0          # Athena, US$ por TB escaneado (mínimo 10 MB por consulta)
ATHENA_MIN_BYTES = 10 * 1024 ** 2


def aws(*args: str) -> dict:
    salida = subprocess.run(["aws", *args, "--output", "json"], check=True, capture_output=True, text=True).stdout
    return json.loads(salida) if salida.strip() else {}


def escribir(nombre: str, filas: list[dict]) -> None:
    with open(EVID / nombre, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(filas[0].keys()))
        w.writeheader()
        w.writerows(filas)
    print(f"-> docs/evidencias/{nombre}")


def cuenta_y_bucket() -> tuple[str, str]:
    cuenta = aws("sts", "get-caller-identity")["Account"]
    return cuenta, f"preciojusto-datalake-{cuenta}"


# ------------------------------------------------------------------ 1. Glue
def corrida_glue(id_corrida: str | None) -> tuple[list[dict], dict[str, str]]:
    if not id_corrida:
        corridas = aws("glue", "get-workflow-runs", "--name", FLUJO, "--max-results", "10")["Runs"]
        completas = [r for r in corridas if r["Status"] == "COMPLETED" and r["Statistics"]["FailedActions"] == 0
                     and r["Statistics"]["SucceededActions"] == r["Statistics"]["TotalActions"]]
        if not completas:
            raise SystemExit("No hay una corrida completa y sin fallas del flujo")
        id_corrida = max(completas, key=lambda r: r["StartedOn"])["WorkflowRunId"]
    run = aws("glue", "get-workflow-run", "--name", FLUJO, "--run-id", id_corrida, "--include-graph")["Run"]
    filas, ids_job = [], {}
    for nodo in run["Graph"]["Nodes"]:
        if nodo["Type"] == "JOB":
            for jr in nodo.get("JobDetails", {}).get("JobRuns", []):
                dpu = jr.get("NumberOfWorkers", 2) * 1.0          # G.1X = 1 DPU por worker
                seg = jr.get("ExecutionTime", 0)
                ids_job[nodo["Name"]] = jr["Id"]
                filas.append({"paso": nodo["Name"], "tipo": "job Spark (Glue 5.0, 2 x G.1X)",
                              "estado": jr["JobRunState"], "inicio_utc": jr["StartedOn"][:19],
                              "segundos": seg, "dpu": dpu,
                              # Glue cobra por segundo con mínimo de 1 minuto.
                              "costo_estimado_usd": round(dpu * max(seg, 60) / 3600 * PRECIO_DPU_HORA, 4)})
        elif nodo["Type"] == "CRAWLER":
            for c in nodo.get("CrawlerDetails", {}).get("Crawls", []):
                # list-crawls trae la duración y las DPU-hora que AWS factura.
                crawl = next((k for k in aws("glue", "list-crawls", "--crawler-name", nodo["Name"])["Crawls"]
                              if k.get("CrawlId") == c.get("LogGroup", "") or
                              k["StartTime"][:16] == c.get("StartedOn", "")[:16]), {})
                seg = round(_epoch(crawl["EndTime"]) - _epoch(crawl["StartTime"])) if crawl.get("EndTime") else ""
                dpu_h = crawl.get("DPUHour")
                filas.append({"paso": f"{nodo['Name']} (crawler)", "tipo": "crawler (Glue Data Catalog)",
                              "estado": c["State"], "inicio_utc": c.get("StartedOn", "")[:19], "segundos": seg,
                              "dpu": f"{dpu_h} DPU-hora" if dpu_h is not None else "",
                              "costo_estimado_usd": round(dpu_h * PRECIO_DPU_HORA, 4) if dpu_h is not None else ""})
    filas.sort(key=lambda f: f["inicio_utc"])
    filas.append({"paso": "TOTAL", "tipo": f"flujo {FLUJO}, corrida {id_corrida}", "estado": run["Status"],
                  "inicio_utc": run["StartedOn"][:19],
                  "segundos": round(_epoch(run["CompletedOn"]) - _epoch(run["StartedOn"])),
                  "dpu": "", "costo_estimado_usd": round(sum(f["costo_estimado_usd"] for f in filas
                                                             if isinstance(f["costo_estimado_usd"], float)), 4)})
    return filas, ids_job


def _epoch(marca: str) -> float:
    from datetime import datetime
    return datetime.fromisoformat(marca).timestamp()


# ---------------------------------------------------------------- 2. Athena
INDICADORES_SQL = """
SELECT count(*)                                               AS ordenes_total,
       count_if(es_mpt)                                       AS ordenes_mpt,
       round(sum(CASE WHEN es_mpt THEN total END), 2)         AS monto_mpt,
       count(DISTINCT acuerdo_marco)                          AS acuerdos_marco,
       count_if(es_mpt AND anio = '2025')                     AS ordenes_mpt_2025,
       count_if(flag_estado_adverso)                          AS estado_adverso_total
FROM preciojusto.ordenes_nacional
"""
PODA_SQL = """
SELECT count(*) AS ordenes_mpt_2025_con_poda
FROM preciojusto.ordenes_nacional
WHERE anio = '2025' AND es_mpt
"""


def athena(sql: str) -> tuple[dict, dict]:
    qid = aws("athena", "start-query-execution", "--work-group", "preciojusto",
              "--query-string", sql)["QueryExecutionId"]
    while True:
        q = aws("athena", "get-query-execution", "--query-execution-id", qid)["QueryExecution"]
        if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if q["Status"]["State"] != "SUCCEEDED":
        raise RuntimeError(q["Status"].get("StateChangeReason", q["Status"]["State"]))
    filas = aws("athena", "get-query-results", "--query-execution-id", qid)["ResultSet"]["Rows"]
    cab = [c["VarCharValue"] for c in filas[0]["Data"]]
    val = [c.get("VarCharValue") for c in filas[1]["Data"]]
    return dict(zip(cab, val)), q["Statistics"]


def indicadores_athena() -> list[dict]:
    esperado = {r["indicador"]: float(r["informe"]) for r in csv.DictReader(open(EVID / "sustitucion_duckdb.csv"))}
    filas = []
    for sql in (INDICADORES_SQL, PODA_SQL):
        valores, est = athena(sql)
        escaneado = int(est.get("DataScannedInBytes", 0))
        for k, v in valores.items():
            ref = esperado.get(k, esperado.get("ordenes_mpt_2025") if k == "ordenes_mpt_2025_con_poda" else None)
            filas.append({"indicador": k, "informe": ref, "athena": float(v),
                          "coincide": ref is not None and abs(float(v) - ref) < 0.005,
                          "mb_escaneados": round(escaneado / 1024 ** 2, 3),
                          "ms_motor": est.get("EngineExecutionTimeInMillis"),
                          "costo_usd": round(max(escaneado, ATHENA_MIN_BYTES) / 1024 ** 4 * PRECIO_ATHENA_TB, 6)})
    return filas


# ------------------------------------------- 3. Glue frente a la corrida local
def descargar_evidencias(bucket: str, ids_job: dict[str, str]) -> dict[str, Path]:
    modulos = {"preciojusto-ingesta-f1": "src.ingesta.fuente1_ordenes",
               "preciojusto-limpieza-f1": "src.limpieza.fuente1_limpieza",
               "preciojusto-consumo": "src.consumo.construir_consumo",
               "preciojusto-modelo-mllib": "analisis.modelo_mllib"}
    rutas = {}
    for job, jr in ids_job.items():
        destino = EVID / "aws" / job
        subprocess.run(["aws", "s3", "sync", f"s3://{bucket}/evidencias/{modulos[job]}/{jr}/", str(destino),
                        "--only-show-errors", "--delete"], check=True)
        rutas[job] = destino
    return rutas


def comparar(rutas: dict[str, Path]) -> list[dict]:
    def j(p: Path) -> dict:
        return json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}

    filas = []

    def fila(etapa, metrica, local, glue, comparable=True):
        nota = ""
        if not comparable:
            coincide, nota = "n/a", "depende del entorno; no se compara"
        elif str(local) == str(glue):
            coincide = True
        else:
            try:
                dif = abs(float(local) - float(glue))
            except (TypeError, ValueError):
                dif = None
            # GBT suma en coma flotante en otro orden si cambia el particionado:
            # diferencias en el 4.º decimal son ruido numérico, no otro modelo.
            coincide = dif is not None and dif <= 0.0002
            nota = f"diferencia {dif:.4f} (redondeo de coma flotante)" if coincide else "DIFERENTE"
        filas.append({"etapa": etapa, "metrica": metrica, "local": local, "glue": glue,
                      "coincide": coincide, "nota": nota})

    lim_l, lim_g = j(EVID / "metricas_limpieza_fuente1.json"), j(rutas["preciojusto-limpieza-f1"] / "metricas_limpieza_fuente1.json")
    for k in ("archivos", "registros_leidos", "registros_validos", "registros_cuarentena", "cuadra"):
        fila("limpieza", k, lim_l.get(k), lim_g.get(k))
    fila("limpieza", "segundos", lim_l.get("segundos"), lim_g.get("segundos"), comparable=False)
    con_l, con_g = j(EVID / "metricas_consumo.json"), j(rutas["preciojusto-consumo"] / "metricas_consumo.json")
    for k in ("ordenes_nacional", "ordenes_mpt", "registros_persona_natural", "ruc_pn_distintos",
              "seudonimos_distintos", "colisiones", "pn_en_claro", "items_orden_mpt", "ordenes_mpt_integradas"):
        fila("consumo", k, con_l.get(k), con_g.get(k))
    ml_l, ml_g = j(EVID / "seccion4_mllib_resumen.json"), j(rutas["preciojusto-modelo-mllib"] / "seccion4_mllib_resumen.json")
    for k in ("ordenes_entrenamiento", "ordenes_prueba", "umbral_residuo_log10", "mpt_2026_ordenes", "mpt_2026_alertas"):
        fila("modelo MLlib", k, ml_l.get(k), ml_g.get(k))
    fila("modelo MLlib", "spark_master", ml_l.get("spark_master"), ml_g.get("spark_master") or "Glue (YARN)",
         comparable=False)
    fila("modelo MLlib", "segundos_entrenamiento", ml_l.get("segundos_entrenamiento"),
         ml_g.get("segundos_entrenamiento"), comparable=False)
    ev_l = list(csv.DictReader(open(EVID / "seccion4_mllib_evaluacion.csv", encoding="utf-8")))
    ev_p = rutas["preciojusto-modelo-mllib"] / "seccion4_mllib_evaluacion.csv"
    ev_g = list(csv.DictReader(open(ev_p, encoding="utf-8"))) if ev_p.exists() else []
    for a, b in zip(ev_l, ev_g):
        for k in ("gbt_rmse", "gbt_mae", "gbt_r2"):
            fila("modelo MLlib", f"{k} ({a['conjunto']})", a[k], b[k])
    return filas


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--corrida", help="id de la corrida del flujo (por defecto, la última completa)")
    a = ap.parse_args()
    _, bucket = cuenta_y_bucket()
    filas, ids_job = corrida_glue(a.corrida)
    escribir("aws_corrida_glue.csv", filas)
    escribir("aws_athena_indicadores.csv", indicadores_athena())
    escribir("aws_comparacion_local_vs_glue.csv", comparar(descargar_evidencias(bucket, ids_job)))


if __name__ == "__main__":
    main()
