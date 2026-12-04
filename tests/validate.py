"""Offline validation using quarantined ground_truth_tag (NEVER feeds production ranking)."""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore  # noqa: E402
from backend.intelligence import IntelligencePipeline  # noqa: E402
from backend.validation import evaluate_offline  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def main():
    store = DataStore(DATA)
    store.load_baseline()
    pipe = IntelligencePipeline(store)

    # Confirm production queue never sees ground_truth_tag
    q = pipe.run_fusion()
    assert all("ground_truth_tag" not in str(it) for it in q)

    report = evaluate_offline(DATA, scale="200k" if (DATA / "scale_200k").exists() else "starter")
    assert report["quarantine_verified"]
    assert report["holdout"]["accepted"] == 2 and report["holdout"]["rejected"] == 0
    print("OFFLINE ACCURACY REPORT:", json.dumps(report, indent=2))
    print("VALIDATION PASSED (ground_truth_tag quarantined)")


if __name__ == "__main__":
    main()
