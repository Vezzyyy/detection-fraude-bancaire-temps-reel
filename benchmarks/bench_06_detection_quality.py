"""Benchmark 6 : Qualité de détection (précision/rappel/F1) & lag de pipeline."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from benchmarks.utils import save_bar_chart, save_csv, save_json
from src.common.metrics import percentiles
from src.config.settings import get_settings
from src.scoring.evaluate import evaluate_predictions


def run_benchmark(
    ground_truth_path: Path,
    predictions_path: Path,
) -> dict[str, Any]:
    eval_res = evaluate_predictions(ground_truth_path, predictions_path)
    lats: list[float] = []
    with predictions_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            if "score_latency_ms" in row:
                lats.append(float(row["score_latency_ms"]))

    results: dict[str, Any] = {
        "benchmark": "detection_quality_and_latency",
        **eval_res,
        "scoring_latency": percentiles(lats),
    }
    save_json("06_detection_quality", results)
    rows = [
        {"scenario": sc, **stats}
        for sc, stats in eval_res["per_scenario"].items()
    ]
    save_csv("06_detection_quality", rows)

    fraud_scenarios = [sc for sc in eval_res["per_scenario"] if sc != "LEGIT"]
    if fraud_scenarios:
        save_bar_chart(
            "06_detection_recall_by_scenario.png",
            "Taux de détection par scénario de fraude (%)",
            "Scénario",
            "Taux de détection (%)",
            fraud_scenarios,
            {
                "Détection (%)": [
                    eval_res["per_scenario"][sc]["detection_rate_pct"]
                    for sc in fraud_scenarios
                ]
            },
        )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--scale", default="small")
    parser.add_argument("--predictions", type=Path, default=None)
    args = parser.parse_args()
    settings = get_settings()
    gt = settings.data_dir / args.scale / "ground_truth.jsonl"
    pred = args.predictions or (settings.data_dir / args.scale / "predictions_val.jsonl")
    print(json.dumps(run_benchmark(gt, pred), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
