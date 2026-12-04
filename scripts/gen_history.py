"""Documented 28-day synthetic baseline generator (labelled generated; originals untouched)."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def main():
    store = DataStore(DATA)
    store.load_baseline()
    real = [r for r in store.dma_metrics if not r.get("is_synthetic")]
    synth = [r for r in store.dma_metrics if r.get("is_synthetic")]
    print(f"real={len(real)} generated={len(synth)} (28/dma={len(store.dma_master)*28})")


if __name__ == "__main__":
    main()
