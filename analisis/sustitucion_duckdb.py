"""Prueba de sustitución del motor (subsección 2.3): la misma zona procesada,
leída con DuckDB en lugar de Spark, debe reproducir los indicadores del informe.

Lee processed/ordenes_compra/v1 (Parquet particionado escrito por Spark) sin
convertir nada y calcula indicadores que el informe obtuvo con Spark/pandas.

Uso: .venv/bin/python -m analisis.sustitucion_duckdb
"""
from __future__ import annotations

import time

import duckdb
import pandas as pd

from analisis.comun import RAIZ, guardar

ESPERADO = {  # cifras del informe (secciones 3.1, 3.4, 4.1 y Tabla 3.13)
    "ordenes_total": 511_782,
    "ordenes_mpt": 1_231,
    "monto_mpt": 17_636_889.10,
    "acuerdos_marco": 30,
    "ordenes_mpt_2025": 376,
    "estado_adverso_total": 340,
}


def main() -> None:
    ruta = str(RAIZ / "datalake" / "processed" / "ordenes_compra" / "v1" / "**" / "*.parquet")
    con = duckdb.connect()
    t0 = time.perf_counter()
    r = con.execute(f"""
        SELECT count(*)                                         AS ordenes_total,
               count(*) FILTER (WHERE es_mpt)                    AS ordenes_mpt,
               round(sum(total) FILTER (WHERE es_mpt), 2)        AS monto_mpt,
               count(DISTINCT acuerdo_marco)                     AS acuerdos_marco,
               count(*) FILTER (WHERE es_mpt AND anio = 2025)    AS ordenes_mpt_2025,
               count(*) FILTER (WHERE flag_estado_adverso)       AS estado_adverso_total
        FROM read_parquet('{ruta}', hive_partitioning = true)
    """).fetchdf().iloc[0]
    seg = time.perf_counter() - t0
    filas = [{"indicador": k, "informe": v, "duckdb": float(r[k]), "coincide": abs(float(r[k]) - v) < 0.005}
             for k, v in ESPERADO.items()]
    df = pd.DataFrame(filas)
    df["segundos_consulta"] = round(seg, 3)
    df["duckdb_version"] = duckdb.__version__
    guardar(df, "sustitucion_duckdb.csv")
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()
