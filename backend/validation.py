"""Offline validation against quarantined ground_truth_tag labels.

IMPORTANT: Strictly offline evaluation only. Neither IntelligencePipeline nor
/api/queue ever reads `ground_truth_tag`.
"""
from __future__ import annotations

import csv
from pathlib import Path
from typing import Any, Dict, List, Tuple

from .ingestion import DataStore, clean_null
from .intelligence import IntelligencePipeline

POSITIVE_TAGS = {"physical_leak_onset", "heat_demand_surge"}
ANOMALY_PATTERNS = {
    "night_flow_uplift",
    "heat_demand_plus_leak",
    "night_flow_uplift + report_cluster",
    "heat_demand_plus_leak (multi-cause)",
}


def _classify_true(tag: str) -> str:
    t = (tag or "").strip().lower()
    if t in POSITIVE_TAGS:
        return "anomaly"
    if t == "billing_batch_artifact":
        return "artifact"
    return "normal"


def _classify_pred(pattern: str) -> str:
    if pattern in ANOMALY_PATTERNS:
        return "anomaly"
    if pattern == "billing_artifact":
        return "artifact"
    return "normal"


def _binary_metrics(pairs: List[Tuple[str, str]]) -> Dict[str, Any]:
    tp = sum(1 for yt, yp in pairs if yt == "anomaly" and yp == "anomaly")
    fp = sum(1 for yt, yp in pairs if yt != "anomaly" and yp == "anomaly")
    tn = sum(1 for yt, yp in pairs if yt != "anomaly" and yp != "anomaly")
    fn = sum(1 for yt, yp in pairs if yt == "anomaly" and yp != "anomaly")
    n = len(pairs)
    acc = (tp + tn) / n if n else 0.0
    prec = tp / (tp + fp) if (tp + fp) else 1.0
    rec = tp / (tp + fn) if (tp + fn) else 1.0
    f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
    multiclass_acc = sum(1 for yt, yp in pairs if yt == yp) / n if n else 0.0
    return {
        "support": n,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "accuracy": round(acc, 4),
        "multiclass_accuracy": round(multiclass_acc, 4),
        "precision": round(prec, 4),
        "recall": round(rec, 4),
        "f1": round(f1, 4),
    }


def _eval_pack(data_dir: Path, scale: str) -> Dict[str, Any]:
    store = DataStore(data_dir)
    store.load_baseline(scale=scale)
    pipe = IntelligencePipeline(store)
    queue = pipe.run_fusion()
    q_by_dma = {it["dma_id"]: it for it in queue}

    # Read quarantined ground_truth_tag strictly offline from CSVs
    true_by_dma_latest: Dict[str, Tuple[str, str]] = {}
    csv_files = [data_dir / "samples" / "dma_metrics.csv"]
    if scale in ("50k", "200k"):
        f_scale = data_dir / f"scale_{scale}" / f"dma_metrics_{scale}.csv"
        if f_scale.exists():
            csv_files.append(f_scale)

    for path in csv_files:
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            for row in csv.DictReader(f):
                did = clean_null(row.get("dma_id"))
                ts = row.get("ts") or ""
                if not did:
                    continue
                prev = true_by_dma_latest.get(did)
                if prev is None or ts >= prev[0]:
                    true_by_dma_latest[did] = (ts, row.get("ground_truth_tag") or "")

    pairs: List[Tuple[str, str]] = []
    artifact_rows_checked = 0
    artifact_rows_correct = 0
    for did, (_ts, tag) in true_by_dma_latest.items():
        yt = _classify_true(tag)
        pred_pat = q_by_dma.get(did, {}).get("roles", {}).get("temporal_nrw", {}).get("pattern", "stable_baseline")
        yp = _classify_pred(pred_pat)
        pairs.append((yt, yp))
        if yt == "artifact":
            artifact_rows_checked += 1
            if yp == "artifact":
                artifact_rows_correct += 1

    # Also test Scenario A billing artifact & holdout injection on the same pack
    store_a = DataStore(data_dir)
    store_a.load_baseline(scale=scale)
    store_a.replay_scenario("a")
    pipe_a = IntelligencePipeline(store_a)
    jtr_pat = pipe_a.role_temporal_nrw("DMA-JTR-002").get("pattern")
    artifact_rows_checked += 1
    if jtr_pat == "billing_artifact":
        artifact_rows_correct += 1
    pairs.append(("artifact", _classify_pred(jtr_pat or "")))

    metrics = _binary_metrics(pairs)
    metrics["billing_artifact_accuracy"] = round(
        artifact_rows_correct / artifact_rows_checked if artifact_rows_checked else 1.0, 4
    )
    metrics["dmas_evaluated"] = len(true_by_dma_latest)
    return metrics


def _eval_holdout(data_dir: Path) -> Dict[str, Any]:
    store = DataStore(data_dir)
    store.load_baseline(scale="starter")
    pipe = IntelligencePipeline(store)

    hold_path = data_dir / "samples" / "holdout_injection.csv"
    hold_rows = store._read_csv(hold_path)
    enriched = [
        {
            "dma_id": h["dma_id"],
            "ts": h["ts"],
            "night_flow_kl_h": float(h["night_flow_kl_h"]),
            "metered_consumption_kl": 380.0,
            "inflow_kl": 460.0,
            "data_quality_flags": ["estimated"],
            "ground_truth_tag": h.get("ground_truth_tag"),
        }
        for h in hold_rows
    ]
    acc, rej = store.validate_and_ingest_metrics(enriched, source="holdout", append=True)
    pairs: List[Tuple[str, str]] = []
    for h in hold_rows:
        yt = _classify_true(h.get("ground_truth_tag") or "")
        yp = _classify_pred(pipe.role_temporal_nrw(h["dma_id"]).get("pattern", ""))
        pairs.append((yt, yp))
    out = _binary_metrics(pairs)
    out["accepted"] = len(acc)
    out["rejected"] = len(rej)
    out["labels_quarantined"] = all("ground_truth_tag" not in a for a in acc)
    return out


def evaluate_offline(data_dir: Path, scale: str = "200k") -> Dict[str, Any]:
    starter = _eval_pack(data_dir, "starter")
    holdout = _eval_holdout(data_dir)
    out: Dict[str, Any] = {
        "quarantine_verified": holdout["labels_quarantined"],
        "starter": starter,
        "holdout": holdout,
    }
    if scale in ("50k", "200k") and (data_dir / f"scale_{scale}").exists():
        out[scale] = _eval_pack(data_dir, scale)
    return out
