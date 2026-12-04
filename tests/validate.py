"""Offline validation using quarantined ground_truth_tag (NEVER feeds production ranking)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore  # noqa: E402
from backend.intelligence import IntelligencePipeline  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def main():
    store = DataStore(DATA); store.load_baseline(); pipe = IntelligencePipeline(store)

    # Holdout self-test (partial -> complete; offline labels only)
    hold = store._read_csv(DATA / "samples" / "holdout_injection.csv")
    enriched = [{
        "dma_id": h["dma_id"], "ts": h["ts"], "night_flow_kl_h": float(h["night_flow_kl_h"]),
        "metered_consumption_kl": 380.0, "inflow_kl": 460.0, "data_quality_flags": ["estimated"],
        "ground_truth_tag": h.get("ground_truth_tag"),
    } for h in hold]
    acc, rej = store.validate_and_ingest_metrics(enriched, source="holdout", append=False)
    print("holdout accepted", len(acc), "rejected", len(rej), "labels_quarantined", all("ground_truth_tag" not in a for a in acc))
    assert len(acc) == 2 and not rej

    # Confirm production queue never sees ground_truth_tag
    q = pipe.run_fusion()
    assert all("ground_truth_tag" not in str(it) for it in q)
    print("VALIDATION PASSED (ground_truth_tag quarantined)")


if __name__ == "__main__":
    main()
