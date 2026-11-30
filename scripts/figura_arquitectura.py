"""Diagrama de arquitectura (Figura 2.1): producción en AWS (Ruta B), tal como
quedó desplegada con aws/desplegar.sh (sección 3.9).

Capas de arriba hacia abajo; a la derecha de cada flecha, el contrato que la
capa siguiente espera. El código de src/ es el mismo que corre en el entorno de
desarrollo: solo cambian base_path (s3://...) y el motor que lo ejecuta (Glue).
Lo que corre en el equipo local (PDF y OCR) se indica como tal.

Uso: .venv/bin/python -m scripts.figura_arquitectura
"""
from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

from src.config import REPO_ROOT  # noqa: E402

TINTA, TINTA_2, CONTRATO = "#1b1b1a", "#4f4d48", "#5a3fa8"
COL = {"fuente": ("#e8f1fb", "#2a78d6"), "ingesta": ("#eaf6ec", "#2f8f46"), "zona": ("#f1ecfa", "#6b4fbb"),
       "proc": ("#fdf2e4", "#d9822b"), "cons": ("#e6f6f5", "#16857c"), "uso": ("#eef0f3", "#55606e"),
       "cuar": ("#fdecec", "#c94141"), "trans": ("#f6f6f4", "#8a8882")}
W, H = 7.1, 7.75
X0, X1 = 0.98, 5.0
XC = 5.12
ALTO, PASO = 0.6, 0.86


def caja(ax, x, y, w, h, titulo, detalle, tipo, punteada=False):
    fondo, borde = COL[tipo]
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=0.06", fc=fondo, ec=borde,
                                lw=1.0, ls=(0, (3, 2)) if punteada else "-"))
    ax.text(x + w / 2, y + h - 0.07, titulo, ha="center", va="top", fontsize=6.5, color=TINTA, fontweight="bold")
    ax.text(x + w / 2, y + h - 0.25, detalle, ha="center", va="top", fontsize=5.8, color=TINTA_2, linespacing=1.25)


def fila(ax, i, capa, cajas, contrato=None):
    y = H - 0.75 - i * PASO - ALTO
    ax.text(0.05, y + ALTO / 2, capa, ha="left", va="center", fontsize=6.8, fontweight="bold", color=TINTA)
    sep = 0.07
    ancho = (X1 - X0 - sep * (len(cajas) - 1)) / len(cajas)
    for k, c in enumerate(cajas):
        caja(ax, X0 + k * (ancho + sep), y, ancho, ALTO, c[0], c[1], c[2], punteada=len(c) > 3 and c[3])
    if contrato:
        xm = (X0 + X1) / 2
        ax.add_patch(FancyArrowPatch((xm, y - 0.01), (xm, y - (PASO - ALTO) + 0.01), arrowstyle="-|>",
                                     mutation_scale=8, lw=0.9, color="#3b3a37"))
        ax.text(XC, y - (PASO - ALTO) / 2, contrato, ha="left", va="center", fontsize=5.5, color=CONTRATO,
                style="italic", linespacing=1.2)
    return y


def main() -> None:
    fig = plt.figure(figsize=(W, H), dpi=250)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, W)
    ax.set_ylim(0, H)
    ax.axis("off")
    ax.text(0.05, H - 0.12, "Producción en AWS (Ruta B), región us-east-1 · servicios administrados, sin clúster que mantener",
            fontsize=6.8, color=TINTA, fontweight="bold", va="top")
    ax.text(0.05, H - 0.31, "El código de src/ es el mismo del entorno de desarrollo: en la nube cambian base_path "
            "(s3://preciojusto-datalake-<cuenta>/) y el motor (AWS Glue 5.0, Spark 3.5)", fontsize=6.0, color=TINTA_2, va="top")
    ax.text(0.05, H - 0.48, "Orquestación: flujo de trabajo de Glue «preciojusto-mensual» (día 10 de cada mes); cada etapa "
            "arranca solo si la anterior terminó bien", fontsize=6.0, color=TINTA_2, va="top")
    ax.text(XC, H - 0.7, "Contrato con la capa siguiente", fontsize=6.2, color=CONTRATO, fontweight="bold")

    fila(ax, 0, "1. Fuentes", [
        ("Fuente 1 · CSV", "Perú Compras, 57 archivos\n511 782 órdenes · 261,7 MB", "fuente"),
        ("Fuente 2a · PDF (OCR)", "Resoluciones de la MPT\n5 docs · 206 págs. escaneadas", "fuente"),
        ("Fuente 2b · PDF (texto)", "Órdenes de SISCATÁLOGO\n1 231 MPT + 500 nacionales", "fuente")],
        "HTTPS; lista oficial de recursos del portal;\nregla de selección declarada en config.yaml")
    fila(ax, 1, "2. Ingesta", [
        ("AWS Glue · job preciojusto-ingesta-f1 (src/ingesta/)", "Descarga a temporal y renombra (atómica) · "
         "reintentos · sube a S3 solo lo nuevo\nIdempotente: el manifiesto (SHA-256) decide qué meses faltan", "ingesta")],
        "_manifiesto.csv por fuente: URL, bytes,\nSHA-256, filas, codificación y fecha")
    fila(ax, 2, "3. Zona cruda", [
        ("Amazon S3 · raw/ordenes_compra/anio=AAAA/mes=MM/", "CSV sin modificar (0,26 GB) · acceso público "
         "bloqueado · cifrado SSE-S3\nLos PDF (con DNI y teléfonos) no se suben: se procesan en el equipo local",
         "zona")],
        "Cabecera de 19 columnas verificada en\ncada archivo; todo se lee como texto")
    fila(ax, 3, "4. Procesa-\nmiento", [
        ("Limpieza y calidad", "job Glue (src/limpieza\ny src/calidad)\n17 reglas en YAML", "proc"),
        ("Extracción PDF", "pdfplumber y Tesseract\n(equipo local);\nsube solo las tablas", "proc"),
        ("Integración", "src/integracion (local)\nclave exacta:\norden_electronica", "proc"),
        ("S3 · cuarentena/", "rechazos con la\nlista de reglas\nincumplidas", "cuar")],
        "Parquet Snappy, particiones anio=/mes=;\nesquema v1 (39 columnas) versionado\njunto a los datos")
    fila(ax, 4, "5. Zona\nprocesada", [
        ("Amazon S3 · processed/", "ordenes_compra/v1 (42,8 MB, escrito por Glue) · items_orden_mpt\n"
         "ordenes_mpt_integradas · resoluciones_mpt_resumen (subidas desde el entorno local)", "zona")],
        "RUC de persona natural → HMAC-SHA256\n(sal en Secrets Manager); el job\nfalla si "
        "encuentra un dato personal")
    fila(ax, 5, "6. Consumo", [
        ("Amazon S3 · consumo/ + Glue Data Catalog (crawler)", "job preciojusto-consumo · 6 tablas: ordenes_nacional · ordenes_mpt · items_orden_mpt\n"
         "ordenes_mpt_integradas · resoluciones_mpt_resumen · items_muestra_nacional",
         "cons")],
        "Solo lectura; nombres de tabla estables;\nla única zona sin datos personales")
    y = fila(ax, 6, "7. Análisis\ny uso", [
        ("Amazon Athena", "grupo preciojusto\ntope de 1 GB por\nconsulta", "uso"),
        ("Modelo (Spark MLlib)", "job Glue: GBTRegressor\nmonto esperado y\nresiduo (sección 4.3)", "uso"),
        ("Tablero de alertas", "Streamlit sobre\nAthena (previsto,\nno desplegado)", "uso", True)])
    ax.text(XC, y + ALTO / 2, "Usuario: Subgerencia de\nAbastecimiento de la MPT", ha="left", va="center",
            fontsize=6.0, color=TINTA, fontweight="bold", linespacing=1.2)

    yt = y - 0.15 - 0.85
    ax.add_patch(FancyBboxPatch((0.05, yt), W - 0.1, 0.85, boxstyle="round,pad=0,rounding_size=0.06",
                                fc=COL["trans"][0], ec=COL["trans"][1], lw=1.0))
    ax.text(0.15, yt + 0.78, "Transversal: seguridad, operación y costo", fontsize=6.6, fontweight="bold", color=TINTA,
            va="top")
    ax.text(0.15, yt + 0.6,
            "IAM: rol PreciojustoGlueRole limitado a su bucket y a su secreto · Secrets Manager: sal HMAC · CloudWatch Logs por corrida\n"
            "Costo: presupuesto mensual de US\\$ 5 en la cuenta · etiqueta Proyecto=PrecioJusto · resultados de Athena y temporales con vencimiento\n"
            "Despliegue reproducible con aws/desplegar.sh (idempotente); reglas, esquema y config.aws.yaml versionados en Git\n"
            "Entorno de desarrollo: el mismo código en Spark local[*] (mediciones de 3.6 y 3.7)",
            fontsize=5.9, color=TINTA_2, va="top", linespacing=1.35)
    fig.savefig(REPO_ROOT / "docs" / "figuras" / "fig_arquitectura.png")
    print(REPO_ROOT / "docs" / "figuras" / "fig_arquitectura.png", round(yt, 2))


if __name__ == "__main__":
    main()
