"""Scale & schema acceptance tests for the 200,000-record (2 lacs) dataset."""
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
    stats = store.load_baseline(scale="200k")
    load_s = time.perf_counter() - t0
    print(f"200k load_baseline took {load_s:.2f}s:", stats)

    manifest = json.loads((DATA / "scale_200k" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["total_records"] == 200000, manifest
    assert stats["scale_records"] == 200000, stats
    assert stats["dmas"] == 100, stats
    assert len(store.dma_metrics) >= 170000, len(store.dma_metrics)
    assert len(store.citizen_reports) >= 16000, len(store.citizen_reports)
    assert len(store.pressure_events) >= 8500, len(store.pressure_events)
    assert len(store.work_orders) >= 4500, len(store.work_orders)
    assert len(store.critical_sites) >= 500, len(store.critical_sites)
    assert len(store.gazetteer) >= 360, len(store.gazetteer)
    assert len(store.crews) >= 48, len(store.crews)
    assert len(store.boundaries.get("features", [])) == 94

    pipe = IntelligencePipeline(store)
    t1 = time.perf_counter()
    q = pipe.run_fusion()
    fusion_ms = (time.perf_counter() - t1) * 1000.0
    t2 = time.perf_counter()
    q_cached = pipe.run_fusion()
    cached_ms = (time.perf_counter() - t2) * 1000.0
    print(f"200k run_fusion (100 DMAs) cold={fusion_ms:.1f}ms, cached={cached_ms:.2f}ms")
    assert len(q) == 100 and len(q_cached) == 100
    assert all("ground_truth_tag" not in str(it) for it in q)

    # Confirm Scenarios A, B, C, D, E work cleanly on 200k scale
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

    print("200K SCALE TESTS PASSED")


if __name__ == "__main__":
    main()
