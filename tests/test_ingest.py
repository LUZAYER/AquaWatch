"""Ingest + scenario self-tests (no server needed).

Run:  python tests/test_ingest.py
Covers: schema validation, invalid_ingest rejection+logging, PII redaction,
pipe-separated flags, literal-null assignee_role, ground_truth_tag stripping,
28-day synthetic baseline (originals untouched + is_synthetic), Scenario B/C,
holdout_injection offline validation.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from backend.ingestion import DataStore, parse_flags, parse_utc, redact_pii  # noqa: E402

DATA = ROOT / "data" / "Data_Pack"


def test_parse_flags():
    assert parse_flags("stale|estimated") == ["stale", "estimated"]
    assert parse_flags("null") == ["ok"]
    assert parse_flags("") == ["ok"]
    assert parse_flags(None) == ["ok"]
    assert parse_flags(["ok"]) == ["ok"]


def test_parse_utc_strict():
    parse_utc("2025-12-01T18:00:00Z")
    try:
        parse_utc("not-a-timestamp"); raise SystemExit("should reject bad ts")
    except ValueError:
        pass
    try:
        parse_utc("2025-12-01T18:00:00"); raise SystemExit("should reject naive ts")
    except ValueError:
        pass


def test_pii_redaction():
    assert "[REDACTED]" in redact_pii("call +8801712345678 or a@b.com")


def main():
    test_parse_flags(); test_parse_utc_strict(); test_pii_redaction()

    store = DataStore(DATA)
    stats = store.load_baseline()
    print("baseline stats:", stats)
    assert stats["dmas"] == 8, stats

    # 28-day synthetic extension; originals untouched
    real = [r for r in store.dma_metrics if not r["is_synthetic"]]
    synth = [r for r in store.dma_metrics if r["is_synthetic"]]
    assert len(synth) == 8 * 28, len(synth)
    assert len(real) == 17, len(real)
    assert all(r["source"] == "synthetic_28d_generator" for r in synth)

    # literal "null" assignee_role
    assert any(w.get("assignee_role") is None for w in store.work_orders.values())
    # ground_truth_tag never in production reports
    assert all("ground_truth_tag" not in r for r in store.citizen_reports)

    # invalid_ingest.csv: every row rejected + logged
    res = store.test_invalid_ingest()
    print("invalid_ingest:", {k: res[k] for k in ("total_rows","accepted","rejected","all_rejected")})
    assert res["accepted"] == 0 and res["all_rejected"], res
    assert len(res["details"]) == res["total_rows"]

    # Scenario B
    store.replay_scenario("b")
    assert "b" in store.active_scenarios
    # Scenario C
    store2 = DataStore(DATA); store2.load_baseline()
    before = [r for r in store2.dma_metrics if r["dma_id"] == "DMA-GUL-014" and not r["is_synthetic"]]
    before_vals = [(r["ts"], r["night_flow_kl_h"], r["metered_consumption_kl"], r["inflow_kl"]) for r in before]
    store2.replay_scenario("c")
    feed = store2.pressure_feed_status["DMA-GUL-014"]
    assert feed["status"] == "stale", feed
    assert store2.pressure_feed_status["DMA-MDP-007"]["status"] == "offline"
    assert store2.pressure_feed_status["DMA-DHN-003"]["status"] == "live"
    after = [r for r in store2.dma_metrics if r["dma_id"] == "DMA-GUL-014" and not r["is_synthetic"]]
    after_vals = [(r["ts"], r["night_flow_kl_h"], r["metered_consumption_kl"], r["inflow_kl"]) for r in after]
    # last known readings + original timestamps retained
    assert before_vals == after_vals, (before_vals, after_vals)
    # flag-only overlay applied (stale/estimated) on last real row
    assert "stale" in after[-1]["data_quality_flags"], after[-1]["data_quality_flags"]

    # holdout_injection offline validation (supply schema-required fields)
    holdout = store2._read_csv(DATA / "samples" / "holdout_injection.csv")
    enriched = []
    for h in holdout:
        enriched.append({
            "dma_id": h["dma_id"], "ts": h["ts"],
            "night_flow_kl_h": float(h["night_flow_kl_h"]),
            "metered_consumption_kl": 400.0, "inflow_kl": 460.0,
            "data_quality_flags": ["ok"], "ground_truth_tag": h.get("ground_truth_tag"),
        })
    acc, rej = store2.validate_and_ingest_metrics(enriched, source="holdout", append=False)
    assert len(acc) == 2 and not rej, (acc, rej)
    assert all("ground_truth_tag" not in a for a in acc)
    print("holdout accepted:", len(acc))

    print("ALL INGEST TESTS PASSED")


if __name__ == "__main__":
    main()
