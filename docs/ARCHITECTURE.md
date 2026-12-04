# AquaPulse Command — Architecture

Water Loss & Leak Prioritization Command Platform (NeuraHack 2026 Final). CPU-only. Reproducible `docker compose up --build`. See `docs/DATA_NOTE.md` for data methodology and `docs/DATA_NOTE.md#limitations--responsible-design` for safe design.

## System diagram

```mermaid
flowchart TD
  subgraph Ingest["Ingest (strict, schema-aware, quirk-handling)"]
    DP[(Data_Pack: samples + scenarios A-E + schemas)] --> ING[ingestion.DataStore]
    API[POST /api/ingest/metrics] --> ING
    SC[POST /api/scenarios/{A-E}/replay] --> ING
    INV[invalid_ingest.csv -> reject + log + PII redact] --> ING
    EXT[28-day synthetic baseline extension<br/>is_synthetic=True; originals untouched] --> ING
  end

  ING --> S1
  ING --> S2
  ING --> S3
  ING --> S4

  subgraph Roles["4 distinct named intelligence roles (CPU-friendly)"]
    S1[1. temporal_nrw<br/>28d baseline + CUSUM + NRW + artifact]
    S2[2. hydraulic_stress<br/>pressure vs demand + WO age + feed staleness]
    S3[3. citizen_reports<br/>TF-IDF dedup + duplicate_of + landmark->DMA + ambiguity]
    S4[4. impact_constraints<br/>critical sites + SLA + crew limits]
  end

  S1 --> FUS
  S2 --> FUS
  S3 --> FUS
  S4 --> FUS

  FUS[[POLICY FUSION LAYER<br/>fusion-policy-v2.1.0<br/>weights 0.40/0.25/0.20/0.15<br/>conflict handling + confidence + review_required]]
  FUS --> FB[Deterministic Fallback Ranker<br/>+ manual review]
  FUS --> DEG[Per-DMA degraded mode<br/>stale/offline feed; role down; bad flag]
  FUS --> RANK[Ranked Investigation Queue<br/>rank, factors, NRW band, next step]
  FUS --> EXP[Bilingual EN/BN evidence-bound explanation<br/>template bound to stored metrics; no invented readings]
  FUS --> SAFE[Safe wording: suspected loss, needs verification, unusual pattern<br/>no illegal-use verdict; no auto-dispatch/billing/valve]

  RANK --> APP[Operator App<br/>React + Google Maps + SVG + 3D<br/>overview + queue + map + cases + reports + system]
  EXP --> APP

  APP --> CASE[Human-owned Case workflow<br/>assign -> act -> resolve/escalate<br/>append-only audit + owner + export]
  CASE --> DB[(SQLite + SQLAlchemy<br/>cases + case_audit)]
  CASE --> S4

  APP --> MON[Observability<br/>GET /health<br/>Prometheus GET /metrics<br/>structured logs; fusion/case/ingest events; PII redaction]
```

## Components

- **`backend/ingestion.py`** — `DataStore`. Strict schema validation vs `data/Data_Pack/schemas`. Rejects + logs invalid rows (negative, bad timestamp, unknown `dma_id`, unknown flag, non-numeric, missing required) with PII redaction. Handles pipe flags, literal `null`, missing `dma_id_hint`, `opened_at`, `assignee_role`, crew `status`, gazetteer `landmark`. Strips `ground_truth_tag`. Scenario A–E replay. Scenario C per-DMA feed status + flag-only overlay (keep last known values + original timestamps). 28-day synthetic baseline. `REFERENCE_NOW=2025-12-01T18:00Z`.
- **`backend/intelligence.py`** — `IntelligencePipeline`. 4 named roles + `POLICY_FUSION` + `deterministic_fallback_rank`. Per-role `_safe` (one role down → fuse rest + surface gap). Disabled-role fault injection. Policy version `fusion-policy-v2.1.0`.
- **`backend/models.py`** — Pydantic schemas (match JSON Schemas; `ground_truth_tag` not a field) + SQLAlchemy ORM `CaseORM`/`CaseAuditORM` + `CaseDatabase` (SQLite; append-only audit; owner preserved; `CASE_ACTIONS`, `CASE_STATUS_MAP`).
- **`backend/main.py`** — FastAPI. `lifespan` startup baseline load. CORS. Prometheus middleware. Routes below. `REFERENCE_NOW`. PII-redacted case inputs.
- **`frontend/index.html`** — zero-build React + CSS variables + Google Maps + hand-rolled SVG charts + 3D score view; `00 Overview` default homepage with architecture diagram & Data ETA; ranked queue; visible 4-role factors; labeled Night Flow vs 28d baseline chart; conflict/degraded/fallback banners; EN/বাংলা toggle (English default); case workflow + audit; scenario replay (focus B & C); fault injection; invalid-ingest test; audit export.
- **`tests/`** — `load_test.py` (async concurrency p50/p95/p99/throughput/error-rate on `/api/queue`); `test_ingest.py` (schema/invalid/holdout/scenario self-tests).

## Fusion policy (`POLICY_VERSION=fusion-policy-v2.1.0`)

Base score = `0.40*temporal + 0.25*hydraulic + 0.20*citizen + 0.15*impact`. Default confidence 0.88; `review_required` false. Then policy overrides:

1. **Billing artifact (Scenario A):** `temporal.artifact` (billing_batch or negative apparent loss + flat inflow) → cap score ≤0.25, confidence 0.55, review, *not a leak*, next=verify billing batch before dispatch. (NOT physical loss.)
2. **Report flood vs flat SCADA (Scenario B):** `citizen.raw_count ≥4` + `temporal.stable_baseline` → cap ≤0.62, confidence 0.48, review, verification-first next step; dedup unique counts; viral reports can't dominate telemetry.
3. **Stale/offline pressure (Scenario C):** `hydraulic.feed_status ∈ {stale,offline}` → per-DMA **degraded_mode**, confidence ≤0.45 (stale)/0.30 (offline), review, retain `last_live_at` + original `last_observation_ts`, `delay_minutes`, overlay `ts`; never high certainty on stale/missing.
4. **Metric flags:** latest `data_quality_flags` has `stale|estimated|interpolated` → confidence ≤0.55 + review + degraded.
5. **Fallback ranker:** any role disabled/error → confidence ≤0.40 + review + `fallback_ranker`, fuse remaining; `POST /api/resilience/fallback-rank` returns deterministic ranking; `run_fusion` catches total failure → fallback. Manual review; no auto-dispatch.
6. **Multi-cause (Scenario D):** `heat_demand_plus_leak` pattern + multi-cause narrative.
7. **Degraded cap:** if `degraded_reasons` non-empty → confidence ≤0.55. **Never show high certainty on stale/missing/conflicting data.**
8. **Safe wording / human ownership:** suspected loss, needs verification, unusual pattern; no illegal-use verdict; no automatic billing/service/valve; **human-owned case**; no auto-dispatch.

## Resilience matrix

| Condition | Behavior |
|---|---|
| Model service unavailable / role down | `_safe` + disabled-role stub; fuse remaining; `fallback_ranker`; `review_required`; confidence ≤0.40; `POST /api/resilience/toggle-role/{role}`; `POST /api/resilience/fallback-rank`; `run_fusion` total catch → `deterministic_fallback_rank` |
| Invalid ingest | reject + log (PII redacted); `POST /api/ingest/test-invalid`; `GET /api/ingest/rejected`; no silent drop; `ground_truth_tag` stripped |
| Stale / delayed pressure | per-DMA `degraded_mode`; timestamps retained; `delay_minutes`; confidence suppressed; human review; no auto-dispatch (Scenario C) |
| Billing artifact | not a leak; confidence adjusted; verify billing (Scenario A) |
| Signal conflict (flood vs flat; multi-cause) | verification-first; lowered hydraulic confidence; conflict note (Scenario B/D) |
| Ambiguous citizen report | flagged; not guessed to a DMA |
| Low confidence | human review; no auto-dispatch |
| DB/cache issue | append-only SQLite; degraded read-only UI; audit not lost; `case_db` retry not required at modest load |
| One role down | fuse remaining; surface gap in `degraded_reasons` |
| Duplicate reports | `duplicate_of` + TF-IDF cosine ≥0.65; capped citizen contribution |
| Work order closed + metrics normalize (Scenario E) | merge WO update; preserve owner; audit append; normalize metric; refresh rank |

## API surface

- `GET /` operator UI (`00 Overview` default homepage); `GET /public`, `/about`, `/privacy`, `/customize`, `/login`, `/register`.
- `GET /health`, `GET /healthz`, `GET /readyz`, `GET /api/version`, `GET /api/config`, `GET /api/public/summary`, `GET /metrics` (Prometheus text).
- `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/auth/users`, `PUT /api/auth/users/{username}/role`, `GET/PUT /api/prefs`.
- `GET /api/queue` (fusion + case + DB read-only fallback); `GET /api/map` (DMAs, boundaries, critical sites, landmarks, pressure events, work orders, geocoded citizen reports); `GET /api/reports` (gazetteer-mapped + deduplicated); `GET /api/system` (dataset inventory, crews, sensors, work orders).
- `GET /api/cases`, `GET /api/cases/{id}`, `GET /api/cases/{id}/audit`, `GET /api/cases/export`, `GET /api/audit/export`, `POST /api/cases/{id}/transition` `{action,owner,notes,resolution_code}`.
- `GET /api/scenarios`, `POST /api/scenarios/{a-e}/replay`, `POST /api/scenarios/reset`, `POST /api/reset`, `POST /api/clock`.
- `POST /api/ingest/test-invalid`, `POST /api/ingest/metrics` `{rows,source}`, `GET /api/ingest/rejected`.
- `GET /api/resilience/roles`, `POST /api/resilience/toggle-role/{role_or_fusion}`, `POST /api/resilience/fallback-rank`.

## Observability
Prometheus: `aquapulse_http_requests_total`, `aquapulse_http_latency_seconds`, `aquapulse_fusion_runs_total`, `aquapulse_fusion_fallback_total`, `aquapulse_case_transitions_total`, `aquapulse_scenario_replays_total`, `aquapulse_ingest_accepted_total`, `aquapulse_ingest_rejected_total`, `aquapulse_role_executions_total`, `aquapulse_degraded_mode_total`. Structured logs; fusion/case/ingest events logged; PII redacted; policy version in API; no hard-coded secrets (`AQUAPULSE_DATA_PACK`, `AQUAPULSE_DB_URL` env).
