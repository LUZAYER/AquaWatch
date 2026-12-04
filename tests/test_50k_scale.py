"""Scale & schema acceptance tests for the 50,000-record scale_50k dataset."""
import json
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore  # noqa: E402
from backend.intelligence import IntelligencePipeline  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def main():
    t0 = time.perf_counter()
    store = DataStore(DATA)
    stats = store.load_baseline(include_50k=True)
    load_s = time.perf_counter() - t0
    print(f"50k load_baseline took {load_s:.2f}s:", stats)

    manifest = json.loads((DATA / "scale_50k" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["total_records"] == 50000, manifest
    assert stats["scale_50k_records"] == 50000, stats
    assert stats["dmas"] == 50, stats
    assert len(store.dma_metrics) >= 42000, len(store.dma_metrics)
    assert len(store.citizen_reports) >= 4000, len(store.citizen_reports)
    assert len(store.pressure_events) >= 2500, len(store.pressure_events)
    assert len(store.work_orders) >= 1200, len(store.work_orders)
    assert len(store.critical_sites) >= 150, len(store.critical_sites)
    assert len(store.gazetteer) >= 90, len(store.gazetteer)
    assert len(store.crews) >= 18, len(store.crews)
    assert len(store.boundaries.get("features", [])) == 44

    pipe = IntelligencePipeline(store)
    t1 = time.perf_counter()
    q = pipe.run_fusion()
    fusion_ms = (time.perf_counter() - t1) * 1000.0
    print(f"50k run_fusion (50 DMAs) took {fusion_ms:.1f}ms")
    assert len(q) == 50
    assert fusion_ms < 2000.0, f"Fusion too slow: {fusion_ms:.1f}ms"
    assert all("ground_truth_tag" not in str(it) for it in q)

    # Confirm Scenarios A, B, C, D, E work cleanly on 50k scale
    store.replay_scenario("a")
    q_a = pipe.run_fusion()
    jtr = next(x for x in q_a if x["dma_id"] == "DMA-JTR-002")
    assert jtr["roles"]["temporal_nrw"]["artifact"] or jtr["pattern"] == "billing_artifact"

    store.replay_scenario("b")
    q_b = pipe.run_fusion()
    dhn = next(x for x in q_b if x["dma_id"] == "DMA-DHN-003")
    assert dhn["roles"]["citizen_reports"]["raw_count"] >= 4 and dhn["review_required"]

    store.replay_scenario("c")
    q_c = pipe.run_fusion()
    gul = next(x for x in q_c if x["dma_id"] == "DMA-GUL-014")
    mdp = next(x for x in q_c if x["dma_id"] == "DMA-MDP-007")
    assert gul["roles"]["hydraulic_stress"]["feed_status"] == "stale"
    assert mdp["roles"]["hydraulic_stress"]["feed_status"] == "offline"
    assert gul["confidence"] <= 0.60 and mdp["confidence"] <= 0.40

    store.replay_scenario("d")
    q_d = pipe.run_fusion()
    mdp_d = next(x for x in q_d if x["dma_id"] == "DMA-MDP-007")
    assert "heat_demand_plus_leak" in mdp_d["pattern"]

    store.replay_scenario("e")
    assert store.work_orders["WO-8831"]["status"] == "closed"

    print("50K SCALE TESTS PASSED")


if __name__ == "__main__":
    main()
