# AquaPulse Command — Data Note (required deliverable)

## Source data
All data is **synthetic**. IDs, zone codes (e.g. `GUL`, `MDP` — not area abbreviations), coordinates, polygons, reports, work orders, crews, pressure events are invented. Base data: `data/Data_Pack/` (copied verbatim from the NeuraHack 2026 `Data_Pack/`; `__MACOSX` macOS artifacts removed; originals untouched). Schemas: `data/Data_Pack/schemas/*.json`. Conventions: `data/Data_Pack/README.md`.

We do **not** use real customer PII; no real utility assets; no production SCADA/CIS. `ground_truth_tag` (e.g. `physical_leak_onset`, `billing_batch_artifact`, `heat_demand_surge`) is **for offline validation only** and is stripped before production ranking. `illegal_connection_review` is a review category only, never a verdict.

## Metric conventions (from pack)
- `ts` UTC (`Z`); daily row at `T00:00:00Z` = day starting then; overlay with intraday `ts` (Scenario B 18:00Z) is point-in-time. Bangladesh local = UTC+6.
- `night_flow_kl_h` = minimum overnight flow kL/h; doesn't change within a day; always < `inflow_kl/24`.
- `inflow_kl` measured DMA inflow/day; `metered_consumption_kl` billed/metered/day. **Apparent loss = `inflow_kl - metered_consumption_kl`**; small & steady normally; widens on leak.
- `data_quality_flags`: CSV single token or pipe-separated; array on ingest. Allowed: `ok|estimated|stale|interpolated|billing_batch`. Unknown token → rejected + logged.
- **`billing_batch`** raises metered only, inflow flat → apparent loss negative → **artifact, not a leak** (e.g. `DMA-DHN-003` 2025-11-30; Scenario A `DMA-JTR-002`).
- **Demand surge (heat)** raises metered + inflow together, night flow flat, apparent loss ~same.
- Measure change against each DMA's own baseline, not absolute levels.

## Known data quirks handled in ingest
- pipe-separated `data_quality_flags` string → array; unknown flag rejected.
- `duplicate_of` set on only some duplicate reports; others need text/time similarity (TF-IDF cosine ≥0.65 + `duplicate_of`).
- Reports mix Bangla/English/Banglish; `language` not always right; some lack lat/lon; ambiguous landmark/no `dma_id_hint` → flagged for review, not guessed.
- Scenario C overlay carries **flags only, no metric values**; keep last known readings + original observation timestamps; overlay `ts` = when flags apply; lower confidence; set `data_quality_flags` to include `stale`.
- `work_orders.csv` writes missing `assignee_role` as literal `null` → `None`. Work order uses `opened_at` (not `created_at`); status enum `open|assigned|in_progress|closed|escalated`. Scenario E merges update by `wo_id`, preserves unchanged fields incl. `assignee_role`/owner + audit history.
- Some reports have no `dma_id_hint`; map landmark/text via `landmark_gazetteer.csv` (pipe-separated aliases BN/EN/Banglish; `landmark`, not `landmark_name`); not complete; ambiguous → review.
- `samples/invalid_ingest.csv` rows must be **rejected + logged** (PII redacted), incl. negative values, bad timestamp, unknown `dma_id`, unknown flag, non-numeric. `inflow_kl` is not schema-required; `metered_consumption_kl` + `night_flow_kl_h` + `data_quality_flags` are.
- `holdout_injection.csv` optional offline self-test; it is partial (`dma_id,ts,night_flow_kl_h,ground_truth_tag,notes_for_team_validation`); supply schema-required `metered_consumption_kl` + `inflow_kl` + `data_quality_flags` for a complete metric; `DMA-BRD-005` row is inject-after-load test, `DMA-UTT-011` negative control. See `tests/test_ingest.py`.
- Map polygons `dma_boundaries.geojson` cover only a subset (2 of 8 DMAs); extending geography optional; missing polygon doesn't block ranking.

## 28-day synthetic baseline extension (required)
Starter metrics cover ~4 days for 3 DMAs + 1 day for rest (17 real rows, 8 DMAs). We **extend history to a 28-day baseline per DMA** to make temporal NRW meaningful (CUSUM vs 28d median). 

**Method** (`ingestion._extend_baseline_28d`, `numpy.random.default_rng(42)`, deterministic):
- For each DMA, take the **earliest real row**; use its `inflow_kl`, `metered_consumption_kl`, `night_flow_kl_h` as base (fallbacks `inflow*0.85`, `inflow/24*0.45`, `1000`).
- Generate **28 synthetic days immediately before** the earliest real row (`ts = earliest - d`, d=1..28).
- `inflow = max(10, base_inflow * N(1, 0.025))`, `metered = max(5, base_metered * N(1,0.025))`, `night_flow = min(inflow/24*0.9, max(1, base_nf * N(1,0.03)))`, rounded 2dp.
- `data_quality_flags = ["ok","synthetic_baseline"]`, `is_synthetic = true`, `source = "synthetic_28d_generator"`.
- **Original real rows are unchanged** (same values, timestamps, flags); generated rows are labelled. Synthetic rows are only used to build the rolling baseline; the **latest observation is always a real row** when one exists. We never synthesize a leak/billing artifact in the generated window; current anomalies come only from real/overlay rows. `ground_truth_tag` is never read.
- Synthetic rows are excluded from artifact/billing detection baseline filtering (`billing_batch` filtered) and from "last known real reading" selection in Scenario C.

## 50,000-Record Extended Scale Dataset (`data/Data_Pack/scale_50k/`)
Generated reproducibly via `scripts/generate_50k_data.py` (`numpy.random.default_rng(2026)`) while keeping `Data_Pack/samples/` starter files untouched:
- **Total generated records:** `50,000` (combining with starter rows yields `50,287` loaded telemetry/entity records in `50k` mode; switchable via `AQUAPULSE_LOAD_50K=1` or `POST /api/dataset/mode/{50k|starter}`).
- `dma_master_50k.csv`: `42` additional Dhaka DMAs (`50` DMAs total across zones `BAN, BAR, BDR, BRD, CHW, DHN, DKN, FRM, GUL, JTR, KFR, KHL, KLB, KLP, KWR, LBG, MDP, MGB, MOT, MRZ, RMP, SHB, SHW, SYD, SYL, UTT`).
- `dma_boundaries_50k.geojson`: `42` polygon geometries (`50` polygons total).
- `dma_metrics_50k.csv`: `42,000` hourly observations (840 hours per DMA across 35 days; starter DMAs stay dated prior to `2025-10-31T00:00:00Z` so Scenario A–E behavior remains deterministic, while new DMAs include leak onset, heat demand surges, `billing_batch` negative apparent-loss rows, and `estimated` flags).
- `citizen_reports_50k.csv`: `4,000` mixed EN/BN/Banglish citizen reports with `duplicate_of` chains, near-duplicate clusters, and occasional unhinted/ambiguous rows.
- `pressure_events_50k.csv`: `2,500` sensor pressure events (`SNS-<ZONE>-<NUM>A`).
- `work_orders_50k.csv`: `1,200` schema-valid work orders across all types and statuses (`null` unassigned handling preserved).
- `critical_sites_50k.csv`: `150` clinics, hospitals, and schools.
- `landmark_gazetteer_50k.csv`: `90` bilingual landmark alias rows.
- `crews_50k.csv`: `18` day/night shift crews across Dhaka zones.

## 200,000-Record (2 Lacs) Extended Scale Dataset (`data/Data_Pack/scale_200k/`)
Generated reproducibly via `scripts/generate_200k_data.py` (`numpy.random.default_rng(202602)`) while keeping `Data_Pack/samples/` starter files untouched:
- **Total generated records:** `200,000` (combining with starter rows yields `200,279` loaded records when `AQUAPULSE_DATA_SCALE=200k`, default in deployment; inspectable live in the **06 Database** explorer and switchable via `POST /api/dataset/mode/{200k|50k|starter}`).
- `dma_master_200k.csv`: `92` additional Dhaka DMAs (`100` DMAs total).
- `dma_boundaries_200k.geojson`: `92` polygon geometries (`94` polygons total).
- `dma_metrics_200k.csv`: `170,000` hourly observations (`1,700` hours × `100` DMAs).
- `citizen_reports_200k.csv`: `16,000` EN/BN/Banglish citizen reports including `duplicate_of` chains, near-duplicates, and ambiguous unhinted rows.
- `pressure_events_200k.csv`: `8,500` sensor pressure events.
- `work_orders_200k.csv`: `4,500` schema-valid work orders.
- `critical_sites_200k.csv`: `500` clinics, hospitals, and schools.
- `landmark_gazetteer_200k.csv`: `360` bilingual landmark alias rows.
- `crews_200k.csv`: `48` shift crews across Dhaka zones.

## Assumptions
- This evening's ops picture reference time = `2025-12-01T18:00:00Z` (`REFERENCE_NOW`); only one night acoustic crew `CREW-N1` available (`CREW-N2` busy, day crews off-shift). Crew limits are surfaced; no auto-dispatch.
- Apparent-loss NRW band is a **suspected** estimate from inflow−metered deltas vs baseline, not a calibrated hydraulic leak-rate; always needs verification.
- CUSUM is a simple resetting cumulative-sum on night flow vs 28d median; no STL/isolation-forest (CPU-friendly, explainable). Confidence is heuristic, not a calibrated probability.
- Demand-surge vs leak separation uses the rule in `role_temporal_nrw`; not a full weather/rainfall model. (Optional rainfall context not used.)
- Scenario C `delay_minutes` computed vs `last_live_at` and Scenario-C reference ts; offline → `None`. Confidence is suppressed on stale/offline/unknown; never high certainty on stale/missing.
- Citizen-text DMA mapping uses gazetteer alias substring + `dma_id_hint`; not complete; ambiguous flagged. TF-IDF on short multilingual text is a starting point, not a trained BN/EN model.
- `pandas` is a declared dependency but ingestion uses `csv` + `numpy` for tighter control; fine.

## Limitations & responsible design
- Synthetic baseline can understate real 28-day seasonality/weather; short real history; generated rows labelled and not used as "current". 
- NRW bands & confidence are uncertain; **suspected loss, needs verification**; no proof of wrongdoing; no automatic billing/service/valve action; **human-owned case** assign→act→resolve/escalate + audit; no auto-dispatch on low confidence/stale/offline.
- Bangla/Banglish NLP not a production-grade model; evidence-bound template alert cites stored metrics; no invented readings. 
- Missing/ambiguous data → lower confidence + review + degraded mode + fallback ranker; never silently guess.
