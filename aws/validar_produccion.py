"""Evidencias de la corrida en AWS (sección 3.9 del informe).

  AWS_PROFILE=bigdata .venv/bin/python -m aws.validar_produccion [--ejecucion ARN]

1. Estado, duración y costo estimado de cada etapa de la última ejecución correcta
   de la máquina de estados (Step Functions)  -> docs/evidencias/aws_corrida_pipeline.csv
2. Indicadores del informe recalculados con Athena sobre la zona de consumo en S3,
   con los bytes escaneados      -> docs/evidencias/aws_athena_indicadores.csv
3. Cifras de la nube frente a las de la corrida local (mismo código, mismos datos)
                                  -> docs/evidencias/aws_comparacion_local_vs_glue.csv
Además descarga las evidencias que escribió cada etapa a docs/evidencias/aws/.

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
MAQUINA = "preciojusto-pipeline"
PRECIO_FARGATE_HORA = 2 * 0.04048 + 12 * 0.004445 + 20 * 0.000111   # 2 vCPU, 12 GB, 40 GB de disco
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


# ------------------------------------------------------- 1. Step Functions
def historial(arn: str) -> list[dict]:
    eventos, token = [], None
    while True:
        args = ["stepfunctions", "get-execution-history", "--execution-arn", arn, "--max-results", "1000"]
        if token:
            args += ["--next-token", token]
        r = aws(*args)
        eventos += r["events"]
        token = r.get("nextToken")
        if not token:
            return eventos


def corrida_pipeline(arn: str | None) -> tuple[list[dict], dict[str, str], str]:
    cuenta = aws("sts", "get-caller-identity")["Account"]
    maquina = f"arn:aws:states:us-east-1:{cuenta}:stateMachine:{MAQUINA}"
    if not arn:
        ok = aws("stepfunctions", "list-executions", "--state-machine-arn", maquina, "--status-filter", "SUCCEEDED",
                 "--max-results", "5")["executions"]
        if not ok:
            raise SystemExit("No hay una ejecución correcta de la máquina de estados")
        arn = max(ok, key=lambda e: e["startDate"])["executionArn"]
    ej = aws("stepfunctions", "describe-execution", "--execution-arn", arn)
    eventos = historial(arn)
    entrada, filas, ids_job = {}, [], {}
    por_id = {e["id"]: e for e in eventos}
    for e in eventos:
        if e["type"].endswith("StateEntered"):
            entrada[e["stateEnteredEventDetails"]["name"]] = e["timestamp"]
        elif e["type"] == "TaskSucceeded":
            # El estado al que pertenece la tarea es el último que entró antes del evento.
            nombre = _estado_de(e, por_id)
            if not nombre.startswith(("1 ", "2 ", "3 ", "4 ", "5 ", "Modelo")):
                continue
            salida = json.loads(e["taskSucceededEventDetails"]["output"])
            seg = round(_epoch(e["timestamp"]) - _epoch(entrada[nombre]))
            if "JobRunId" in salida or "JobName" in salida:
                job, jr = salida.get("JobName"), salida.get("Id") or salida.get("JobRunId")
                run = aws("glue", "get-job-run", "--job-name", job, "--run-id", jr)["JobRun"]
                ids_job[job] = jr
                t = run.get("ExecutionTime", seg)
                filas.append({"etapa": nombre, "servicio": "AWS Glue 5.0 (2 x G.1X)", "estado": run["JobRunState"],
                              "inicio_utc": entrada[nombre][:19], "segundos": t,
                              "costo_estimado_usd": round(2 * max(t, 60) / 3600 * PRECIO_DPU_HORA, 4)})
            else:
                filas.append({"etapa": nombre, "servicio": "ECS Fargate (2 vCPU, 12 GB)", "estado": "SUCCEEDED",
                              "inicio_utc": entrada[nombre][:19], "segundos": seg,
                              "costo_estimado_usd": round(max(seg, 60) / 3600 * PRECIO_FARGATE_HORA, 4)})
    crawls = aws("glue", "list-crawls", "--crawler-name", "preciojusto-consumo")["Crawls"]
    inicio_ej = _epoch(ej["startDate"])
    c = next((k for k in sorted(crawls, key=lambda k: k["StartTime"]) if _epoch(k["StartTime"]) >= inicio_ej), None)
    if c:
        filas.append({"etapa": "6 Crawler de consumo (Glue Data Catalog)", "servicio": "Glue crawler",
                      "estado": c["State"], "inicio_utc": c["StartTime"][:19],
                      "segundos": round(_epoch(c["EndTime"]) - _epoch(c["StartTime"])),
                      "costo_estimado_usd": round(c.get("DPUHour", 0) * PRECIO_DPU_HORA, 4)})
    filas.sort(key=lambda f: f["inicio_utc"])
    filas.append({"etapa": "TOTAL (Step Functions)", "servicio": arn.rsplit(":", 1)[-1], "estado": ej["status"],
                  "inicio_utc": ej["startDate"][:19],
                  "segundos": round(_epoch(ej["stopDate"]) - inicio_ej),
                  "costo_estimado_usd": round(sum(f["costo_estimado_usd"] for f in filas), 4)})
    return filas, ids_job, arn.rsplit(":", 1)[-1]


def _estado_de(evento: dict, por_id: dict) -> str:
    e = evento
    while e:
        if e["type"].endswith("StateEntered"):
            return e["stateEnteredEventDetails"]["name"]
        e = por_id.get(e.get("previousEventId"))
    return ""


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


def descargar_contenedor(bucket: str, ejecucion: str) -> dict[str, Path]:
    rutas = {}
    for modo in ("fuente2", "analitica"):
        destino = EVID / "aws" / f"contenedor-{modo}"
        subprocess.run(["aws", "s3", "sync", f"s3://{bucket}/evidencias/contenedor-{modo}/{ejecucion}/", str(destino),
                        "--only-show-errors", "--delete"], check=True)
        rutas[modo] = destino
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
    v2_l, v2_g = j(EVID / "seccion4_v2_resumen.json"), j(rutas.get("analitica", EVID / "x") / "seccion4_v2_resumen.json")
    for k in ("items_mpt", "items_con_ref_mpt", "items_alerta_precio", "ordenes_alerta_precio", "muestra_etiquetado"):
        fila("modelo revisado (Fargate)", k, v2_l.get(k), v2_g.get(k))
    mb_l, mb_g = j(EVID / "seccion4_resumen_modelo.json"), j(rutas.get("analitica", EVID / "x") / "seccion4_resumen_modelo.json")
    for k in sorted(set(mb_l) & set(mb_g)):
        if isinstance(mb_l[k], (int, float, str)) and not str(k).startswith(("segundos", "fecha")):
            fila("modelo base (Fargate)", k, mb_l[k], mb_g[k])
    lb_p = rutas.get("analitica", EVID / "x") / "linea_base_indicadores.csv"
    if lb_p.exists():
        lb_l = {r["indicador"]: r["valor"] for r in csv.DictReader(open(EVID / "linea_base_indicadores.csv", encoding="utf-8"))}
        lb_g = {r["indicador"]: r["valor"] for r in csv.DictReader(open(lb_p, encoding="utf-8"))}
        iguales = sum(lb_l.get(k) == v for k, v in lb_g.items())
        fila("línea base (Fargate)", "indicadores iguales", len(lb_l), iguales)
    ev_l = list(csv.DictReader(open(EVID / "seccion4_mllib_evaluacion.csv", encoding="utf-8")))
    ev_p = rutas["preciojusto-modelo-mllib"] / "seccion4_mllib_evaluacion.csv"
    ev_g = list(csv.DictReader(open(ev_p, encoding="utf-8"))) if ev_p.exists() else []
    for a, b in zip(ev_l, ev_g):
        for k in ("gbt_rmse", "gbt_mae", "gbt_r2"):
            fila("modelo MLlib", f"{k} ({a['conjunto']})", a[k], b[k])
    return filas


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ejecucion", help="ARN de la ejecución de Step Functions (por defecto, la última correcta)")
    a = ap.parse_args()
    _, bucket = cuenta_y_bucket()
    filas, ids_job, ejecucion = corrida_pipeline(a.ejecucion)
    escribir("aws_corrida_pipeline.csv", filas)
    escribir("aws_athena_indicadores.csv", indicadores_athena())
    rutas = descargar_evidencias(bucket, ids_job)
    rutas.update(descargar_contenedor(bucket, ejecucion))
    escribir("aws_comparacion_local_vs_glue.csv", comparar(rutas))


if __name__ == "__main__":
    main()
