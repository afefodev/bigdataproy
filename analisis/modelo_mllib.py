"""Modelo con Spark MLlib (subsección 4.3): monto esperado de cada orden.

Idea: en lugar de comparar el monto solo con la mediana de su familia, un
GBTRegressor aprende el monto esperado (log10) a partir de la familia, el mes,
el día, la exoneración de IGV y el tipo de proveedor. El puntaje es el residuo
(monto real − esperado): cuánto se aleja la orden de lo que el modelo esperaba.

Todo corre en Spark (DataFrame API + pyspark.ml), así que el mismo script corre
en local[*], en YARN o en AWS Glue cambiando solo config.yaml.

Evaluación (sin fuga temporal): entrena con 2022-2025 y evalúa en 2026.
  * Regresión: RMSE, MAE y R² frente a un predictor ingenuo (mediana de la familia).
  * Alerta: umbral fijado con el MISMO presupuesto de alertas que la regla R3
    (monto > percentil 99,9 de la familia) en 2022-2025, y comparación de ambos
    en 2026: tasa, estabilidad y detección de sobrecostos inyectados (×1,5 a ×20).

Uso: .venv/bin/python -m analisis.modelo_mllib
"""
from __future__ import annotations

import json
import math
import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from src.config import REPO_ROOT, load_config, zone_path
from src.spark_session import get_spark

ANIO_PRUEBA = 2026
MIN_ORDENES = 100
SEMILLA = 20261112
FACTORES = [1.5, 2, 3, 5, 10, 20]
EVID = REPO_ROOT / "docs" / "evidencias"


def escribir(filas: list[dict], nombre: str) -> None:
    import csv
    with open(EVID / nombre, "w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(filas[0]))
        w.writeheader()
        w.writerows(filas)


def main() -> None:
    cfg = load_config()
    spark = get_spark(cfg, "modelo-mllib")
    try:
        df = (spark.read.parquet(zone_path(cfg, "consumo", "ordenes_nacional"))
              .withColumn("anio", F.col("anio").cast("int"))
              .withColumn("familia", F.concat_ws(" | ", "acuerdo_marco", "tipo_procedimiento"))
              .withColumn("igv_cero", F.col("flag_igv_cero").cast("double"))
              .withColumn("mes_d", F.col("mes").cast("double"))
              .withColumn("dia_semana_d", F.col("dia_semana").cast("double"))
              .withColumn("dia_mes_d", F.col("dia_mes").cast("double")))
        train = df.where(F.col("anio") < ANIO_PRUEBA)
        test = df.where(F.col("anio") == ANIO_PRUEBA)

        # Familias con referencia suficiente (mismo criterio que el modelo base)
        ref = (train.groupBy("familia")
               .agg(F.count("*").alias("n"),
                    F.percentile_approx("log10_total", 0.5, 10000).alias("mediana"),
                    F.percentile_approx("total_double", 0.999, 100000).alias("p999"))
               .where(F.col("n") >= MIN_ORDENES))
        train = train.join(F.broadcast(ref), "familia").cache()
        test = test.join(F.broadcast(ref), "familia").cache()

        # --- Pipeline de MLlib --------------------------------------------------
        pipeline = Pipeline(stages=[
            StringIndexer(inputCol="familia", outputCol="familia_idx", handleInvalid="keep"),
            StringIndexer(inputCol="tipo_persona_proveedor", outputCol="tipo_persona_idx", handleInvalid="keep"),
            VectorAssembler(inputCols=["familia_idx", "tipo_persona_idx", "mes_d", "dia_semana_d", "dia_mes_d",
                                       "igv_cero"], outputCol="features"),
            GBTRegressor(featuresCol="features", labelCol="log10_total", predictionCol="pred",
                         maxIter=60, maxDepth=6, maxBins=64, stepSize=0.1, seed=SEMILLA),
        ])
        t0 = time.perf_counter()
        modelo = pipeline.fit(train)
        seg_entrenamiento = time.perf_counter() - t0
        pr_tr = modelo.transform(train).withColumn("residuo", F.col("log10_total") - F.col("pred")).cache()
        pr_te = modelo.transform(test).withColumn("residuo", F.col("log10_total") - F.col("pred")).cache()

        # --- Evaluación de la regresión --------------------------------------
        filas_eval = []
        for nombre, d in [("Entrenamiento (2022-2025)", pr_tr), ("Prueba (2026)", pr_te)]:
            fila = {"conjunto": nombre, "ordenes": d.count()}
            for met in ("rmse", "mae", "r2"):
                fila[f"gbt_{met}"] = round(RegressionEvaluator(labelCol="log10_total", predictionCol="pred",
                                                               metricName=met).evaluate(d), 4)
                fila[f"mediana_familia_{met}"] = round(RegressionEvaluator(labelCol="log10_total",
                                                                           predictionCol="mediana",
                                                                           metricName=met).evaluate(d), 4)
            filas_eval.append(fila)
        escribir(filas_eval, "seccion4_mllib_evaluacion.csv")

        # --- Umbral con el mismo presupuesto que R3 -----------------------------
        r3_tr = pr_tr.where(F.col("total_double") > F.col("p999")).count() / pr_tr.count()
        umbral = pr_tr.approxQuantile("residuo", [1 - r3_tr], 0.0)[0]

        def tasas(d, factor: float = 1.0) -> tuple[float, float]:
            lf = math.log10(factor)
            fila = d.agg(F.avg((F.col("residuo") + F.lit(lf) >= F.lit(umbral)).cast("double")).alias("m4"),
                         F.avg((F.col("total_double") * F.lit(factor) > F.col("p999")).cast("double")).alias("r3")
                         ).collect()[0]
            return 100 * fila["m4"], 100 * fila["r3"]

        c = pr_te.select((F.col("residuo") >= F.lit(umbral)).cast("int").alias("m4"),
                         (F.col("total_double") > F.col("p999")).cast("int").alias("r3"))
        conteo = c.agg(F.sum("m4").alias("m4"), F.sum("r3").alias("r3"),
                       F.sum(F.col("m4") * F.col("r3")).alias("ambas")).collect()[0]
        m4_tr, r3_tr_pct = tasas(pr_tr)
        m4_te, r3_te_pct = tasas(pr_te)
        det = []
        for f in FACTORES:
            m4, r3 = tasas(pr_te, f)
            det.append({"factor_sobrecosto": f, "R3_percentil_999_pct": round(r3, 1), "M4_mllib_gbt_pct": round(m4, 1)})
        escribir(det, "seccion4_mllib_deteccion_inyectada.csv")

        comp = [
            {"metodo": "R3 Monto > percentil 99,9 de la familia", "tasa_2022_2025_pct": round(r3_tr_pct, 3),
             "tasa_2026_pct": round(r3_te_pct, 3), "estabilidad": round(r3_te_pct / r3_tr_pct, 2),
             "detecta_x5_pct": det[3]["R3_percentil_999_pct"], "detecta_x10_pct": det[4]["R3_percentil_999_pct"],
             "alertas_2026": int(conteo["r3"]), "alertas_compartidas": int(conteo["ambas"])},
            {"metodo": "M4 MLlib GBTRegressor: residuo sobre el monto esperado", "tasa_2022_2025_pct": round(m4_tr, 3),
             "tasa_2026_pct": round(m4_te, 3), "estabilidad": round(m4_te / m4_tr, 2),
             "detecta_x5_pct": det[3]["M4_mllib_gbt_pct"], "detecta_x10_pct": det[4]["M4_mllib_gbt_pct"],
             "alertas_2026": int(conteo["m4"]), "alertas_compartidas": int(conteo["ambas"])},
        ]
        escribir(comp, "seccion4_mllib_comparacion.csv")

        gbt = modelo.stages[-1]
        nombres = ["familia", "tipo de proveedor", "mes", "día de la semana", "día del mes", "IGV cero"]
        imp = sorted(({"variable": n, "importancia": round(float(v), 4)}
                      for n, v in zip(nombres, gbt.featureImportances.toArray())), key=lambda r: -r["importancia"])
        escribir(imp, "seccion4_mllib_importancias.csv")

        # MPT 2026: órdenes que el modelo no vio al entrenar
        mpt = pr_te.where("es_mpt")
        alertas_mpt = (mpt.where(F.col("residuo") >= umbral)
                       .select("orden_electronica", "acuerdo_marco", "total_double",
                               F.round(F.pow(F.lit(10.0), "pred"), 2).alias("monto_esperado"),
                               F.round("residuo", 3).alias("residuo_log10"))
                       .orderBy(F.desc("residuo_log10")))
        filas_mpt = [r.asDict() for r in alertas_mpt.collect()]
        if filas_mpt:
            escribir(filas_mpt, "seccion4_mllib_alertas_mpt_2026.csv")

        resumen = {
            "spark_version": spark.version, "spark_master": cfg["spark"]["master"],
            "ordenes_entrenamiento": filas_eval[0]["ordenes"], "ordenes_prueba": filas_eval[1]["ordenes"],
            "segundos_entrenamiento": round(seg_entrenamiento, 1),
            "umbral_residuo_log10": round(umbral, 4), "veces_monto_esperado_en_umbral": round(10 ** umbral, 1),
            "mpt_2026_ordenes": mpt.count(), "mpt_2026_alertas": len(filas_mpt),
        }
        (EVID / "seccion4_mllib_resumen.json").write_text(json.dumps(resumen, indent=2, ensure_ascii=False))
        print(json.dumps(resumen, indent=2, ensure_ascii=False))
        for bloque in (filas_eval, comp, det, imp, filas_mpt):
            for f in bloque:
                print(f)
            print()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
