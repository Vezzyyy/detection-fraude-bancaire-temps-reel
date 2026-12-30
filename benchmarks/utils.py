"""Utilitaires d'export (JSON/CSV/Markdown) et génération de graphiques matplotlib."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import matplotlib
import matplotlib.pyplot as plt
import numpy as np

matplotlib.use("Agg")

RESULTS_DIR = Path(__file__).resolve().parent / "results"
PLOTS_DIR = RESULTS_DIR / "plots"


def ensure_dirs() -> tuple[Path, Path]:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    PLOTS_DIR.mkdir(parents=True, exist_ok=True)
    return RESULTS_DIR, PLOTS_DIR


def save_json(name: str, data: dict[str, Any]) -> Path:
    rdir, _ = ensure_dirs()
    path = rdir / f"{name}.json"
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    return path


def save_csv(name: str, rows: list[dict[str, Any]]) -> Path:
    rdir, _ = ensure_dirs()
    path = rdir / f"{name}.csv"
    if not rows:
        return path
    fieldnames = list(rows[0].keys())
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    return path


def save_bar_chart(
    filename: str,
    title: str,
    xlabel: str,
    ylabel: str,
    categories: list[str],
    series: dict[str, list[float]],
    log_scale: bool = False,
) -> Path:
    _, pdir = ensure_dirs()
    path = pdir / filename
    fig, ax = plt.subplots(figsize=(9, 5))
    x = np.arange(len(categories))
    width = 0.78 / max(1, len(series))
    palette = ["#2563eb", "#dc2626", "#059669", "#d97706", "#7c3aed"]

    for idx, (label, values) in enumerate(series.items()):
        offset = (idx - (len(series) - 1) / 2.0) * width
        bars = ax.bar(x + offset, values, width=width, label=label, color=palette[idx % len(palette)])
        for bar, val in zip(bars, values, strict=False):
            ax.annotate(
                f"{val:.1f}" if val < 100 else f"{val:.0f}",
                xy=(bar.get_x() + bar.get_width() / 2, bar.get_height()),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=8,
            )

    ax.set_title(title, fontsize=12, fontweight="bold")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.set_xticks(x)
    ax.set_xticklabels(categories)
    if log_scale:
        ax.set_yscale("log")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)
    return path
