"""Modelo base (subsección 4.2): puntaje robusto de atipicidad del monto.

z = (log10(monto) - mediana de la familia) / (1,4826 x MAD de la familia)
familia = acuerdo marco x tipo de procedimiento; alerta si z >= 3,5.

Uso: .venv/bin/python -m analisis.modelo_base
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from analisis.comun import (ANIO_PRUEBA, UMBRAL_Z, cargar_nacional, guardar,
                            puntaje_meses_anteriores, puntuar, referencia, EVIDENCIAS)


def main() -> None:
    nac = cargar_nacional()
    train = nac[nac["anio"] < ANIO_PRUEBA].copy()
    test = nac[nac["anio"] == ANIO_PRUEBA].copy()

    # Esquema 1 (evaluación): referencia 2022-2025 aplicada a 2026.
    ref = referencia(train)
    train["z"] = puntuar(train, ref)
    test["z"] = puntuar(test, ref)

    filas = []
    for nombre, d in [("Entrenamiento (2022-2025)", train), ("Prueba (2026)", test)]:
        puntuadas = d["z"].notna().sum()
        alertas = int((d["z"] >= UMBRAL_Z).sum())
        filas.append({"conjunto": nombre, "ordenes": len(d), "puntuadas": int(puntuadas),
                      "cobertura_pct": round(100 * puntuadas / len(d), 2),
                      "alertas": alertas, "tasa_alerta_pct": round(100 * alertas / puntuadas, 3)})
    evaluacion = pd.DataFrame(filas)
    guardar(evaluacion, "seccion4_modelo_evaluacion.csv")

    # Verificación secundaria: ¿el puntaje anticipa estado adverso? (PR-AUC)
    t = test[test["z"].notna()]
    pr_auc = average_precision_score(t["flag_estado_adverso"], t["z"])
    prevalencia = t["flag_estado_adverso"].mean()

    # Esquema 2 (operación): cada orden MPT solo contra meses anteriores.
    mpt = nac[nac["es_mpt"]].copy()
    mpt = mpt.join(puntaje_meses_anteriores(nac, mpt))
    mpt["veces_mediana"] = mpt["total_double"] / 10 ** mpt["mediana_familia_log10"]
    guardar(mpt[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco",
                 "tipo_procedimiento", "total_double", "z", "veces_mediana", "n_referencia"]]
            .sort_values("z", ascending=False), "seccion4_puntaje_mpt.csv")
    alertas_mpt = mpt[mpt["z"] >= UMBRAL_Z].sort_values("z", ascending=False)
    guardar(alertas_mpt[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco",
                         "tipo_procedimiento", "total_double", "veces_mediana", "z"]],
            "seccion4_alertas_mpt.csv")

    meses_mpt = int(mpt["periodo"].nunique())  # meses con al menos una orden de la MPT
    sens = []
    for u in [2.0, 2.5, 3.0, 3.5, 4.0, 5.0]:
        a = int((mpt["z"] >= u).sum())
        sens.append({"umbral_z": u,
                     "tasa_nacional_2022_2025_pct": round(100 * (train["z"] >= u).sum() / train["z"].notna().sum(), 3),
                     "tasa_nacional_2026_pct": round(100 * (test["z"] >= u).sum() / test["z"].notna().sum(), 3),
                     "alertas_mpt": a, "alertas_mpt_por_mes": round(a / meses_mpt, 2)})
    guardar(pd.DataFrame(sens), "seccion4_umbral_sensibilidad.csv")

    resumen = {
        "familias_total": int(nac["familia"].nunique()),
        "familias_con_referencia_2022_2025": int(len(ref)),
        "ordenes_familias_excluidas_2022_2025": int(train["z"].isna().sum()),
        "tasa_alerta_train_pct": float(evaluacion.loc[0, "tasa_alerta_pct"]),
        "tasa_alerta_test_pct": float(evaluacion.loc[1, "tasa_alerta_pct"]),
        "estabilidad_test_sobre_train": round(float(((test["z"] >= UMBRAL_Z).sum() / test["z"].notna().sum()) / ((train["z"] >= UMBRAL_Z).sum() / train["z"].notna().sum())), 2),
        "pr_auc_estado_adverso_2026": round(float(pr_auc), 4),
        "prevalencia_estado_adverso_2026": round(float(prevalencia), 4),
        "adversas_sobre_umbral_2026": int(((t["z"] >= UMBRAL_Z) & t["flag_estado_adverso"]).sum()),
        "mpt_ordenes": int(len(mpt)), "mpt_puntuadas": int(mpt["z"].notna().sum()),
        "mpt_alertas": int(len(alertas_mpt)),
        "mpt_monto_alertado": round(float(alertas_mpt["total_double"].sum()), 2),
        "mpt_pct_sobre_mediana": round(100 * float((mpt["z"] > 0).sum() / len(mpt)), 1),
    }
    (EVIDENCIAS / "seccion4_resumen_modelo.json").write_text(json.dumps(resumen, indent=2, ensure_ascii=False))
    print(evaluacion.to_string(index=False))
    print(pd.DataFrame(sens).to_string(index=False))
    print(alertas_mpt[["orden_electronica", "fecha_formalizacion_dia", "acuerdo_marco", "total_double", "veces_mediana", "z"]].to_string(index=False))
    print(json.dumps(resumen, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
