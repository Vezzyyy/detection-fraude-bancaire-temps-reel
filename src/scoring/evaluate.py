"""Évaluation qualité de détection (précision, rappel, F1 global et par scénario).

Lit séparément `ground_truth.jsonl` et `predictions.jsonl` (le moteur de détection
ne voit JAMAIS `ground_truth.jsonl`).
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path
from typing import Any


def evaluate_predictions(ground_truth_path: Path, predictions_path: Path) -> dict[str, Any]:
    gt_by_tx: dict[str, dict[str, Any]] = {}
    with ground_truth_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            gt_by_tx[row["tx_id"]] = row

    pred_by_tx: dict[str, dict[str, Any]] = {}
    with predictions_path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            pred_by_tx[row["tx_id"]] = row

    tp = fp = fn = tn = 0
    per_scenario: dict[str, dict[str, int]] = defaultdict(lambda: {"total": 0, "detected": 0})
    rule_hits: dict[str, int] = defaultdict(int)

    for tx_id, pred in pred_by_tx.items():
        gt = gt_by_tx.get(tx_id)
        if gt is None:
            continue
        is_fraud = bool(gt["is_fraud"])
        is_alert = bool(pred["is_alert"])
        scenario = str(gt["scenario"])
        per_scenario[scenario]["total"] += 1
        if is_alert:
            per_scenario[scenario]["detected"] += 1
            for r in pred.get("rules", []):
                rule_hits[r] += 1

        if is_fraud and is_alert:
            tp += 1
        elif (not is_fraud) and is_alert:
            fp += 1
        elif is_fraud and (not is_alert):
            fn += 1
        else:
            tn += 1

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    scenarios_out: dict[str, dict[str, Any]] = {}
    for sc, stats in sorted(per_scenario.items()):
        rate = stats["detected"] / stats["total"] if stats["total"] > 0 else 0.0
        scenarios_out[sc] = {
            "total": stats["total"],
            "detected": stats["detected"],
            "detection_rate_pct": round(rate * 100.0, 2),
        }

    return {
        "evaluated_tx": tp + fp + fn + tn,
        "confusion_matrix": {"tp": tp, "fp": fp, "fn": fn, "tn": tn},
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
        "per_scenario": scenarios_out,
        "rule_hits": dict(sorted(rule_hits.items(), key=lambda x: -x[1])),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Évaluation précision/rappel/F1")
    parser.add_argument("--ground-truth", type=Path, required=True)
    parser.add_argument("--predictions", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(evaluate_predictions(args.ground_truth, args.predictions), indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
