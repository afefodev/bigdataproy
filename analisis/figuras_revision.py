"""Figura de la subsección 4.3 a partir de las evidencias reales.

Lee seccion4_v2_deteccion_inyectada_monto.csv y seccion4_v2_deteccion_inyectada_item.csv
(producidos por analisis/revision_modelo.py) y genera docs/figuras/fig_deteccion_inyectada.png.

Uso: .venv/bin/python -m analisis.figuras_revision
"""
from __future__ import annotations

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

from analisis.comun import EVIDENCIAS, FIGURAS  # noqa: E402

TINTA, TINTA_2, GRILLA = "#0b0b0b", "#52514e", "#e4e3df"
AZUL, NARANJA, GRIS = "#2a78d6", "#d9822b", "#9a9893"

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 8.5, "axes.edgecolor": GRILLA,
                     "axes.labelcolor": TINTA_2, "xtick.color": TINTA_2, "ytick.color": TINTA_2,
                     "axes.spines.top": False, "axes.spines.right": False})


def _fmt(v: float) -> str:
    return f"×{v:g}".replace(".", ",")


def main() -> None:
    monto = pd.read_csv(EVIDENCIAS / "seccion4_v2_deteccion_inyectada_monto.csv")
    item = pd.read_csv(EVIDENCIAS / "seccion4_v2_deteccion_inyectada_item.csv")
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(6.6, 2.7), dpi=220, sharey=True)
    x = range(len(monto))

    series = [(c, s) for c in monto.columns[1:] for s in [c]]
    estilo = {"M1": (AZUL, "-", 2.0), "M3": (AZUL, ":", 1.2), "R3": (NARANJA, "--", 1.6), "R1": (GRIS, ":", 1.2)}
    for col, _ in series:
        cod = col.split(" ")[0]
        if cod not in estilo:
            continue
        color, ls, lw = estilo[cod]
        nombre = {"M1": "Puntaje z ≥ 3,5 (modelo base)", "R3": "Regla: > percentil 99,9 de la familia",
                  "R1": "Regla: monto fijo ≥ S/ 2,5 M",
                  "M3": "Puntaje z, mismo n.º de alertas que R3"}[cod]
        a1.plot(x, monto[col], color=color, ls=ls, lw=lw, marker="o", ms=3, label=nombre)
    a1.set_xticks(list(x), [_fmt(v) for v in monto["factor_sobrecosto"]])
    a1.set_title("A. Sobrecosto en toda la orden\n(2 000 órdenes nacionales de 2026)", fontsize=8.5, color=TINTA, loc="left")
    a1.set_xlabel("Factor de sobrecosto inyectado")
    a1.set_ylabel("% de órdenes detectadas")

    xi = range(len(item))
    a2.plot(xi, item["detecta_puntaje_monto_pct"], color=AZUL, lw=2, marker="o", ms=3, label="Puntaje de monto")
    a2.plot(xi, item["detecta_regla_precio_pct"], color=NARANJA, lw=2, marker="o", ms=3, label="Regla de precio unitario (≥ 2× ref.)")
    a2.plot(xi, item["detecta_combinado_pct"], color=TINTA, lw=1, ls="--", label="Modelo revisado (cualquiera)")
    a2.set_xticks(list(xi), [_fmt(v) for v in item["factor_sobrecosto_item"]])
    a2.set_title("B. Sobrecosto en un ítem de una orden MPT\n(1 000 ítems al azar)", fontsize=8.5, color=TINTA, loc="left")
    a2.set_xlabel("Factor de sobrecosto inyectado")

    for a in (a1, a2):
        a.set_ylim(0, 100)
        a.grid(axis="y", color=GRILLA, lw=0.8)
        a.set_axisbelow(True)
        a.legend(frameon=False, fontsize=7, loc="upper left")
    fig.tight_layout()
    FIGURAS.mkdir(parents=True, exist_ok=True)
    fig.savefig(FIGURAS / "fig_deteccion_inyectada.png")
    plt.close(fig)
    print(FIGURAS / "fig_deteccion_inyectada.png")


if __name__ == "__main__":
    main()
