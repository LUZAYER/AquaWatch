# AquaPulse Command — Water Loss & Leak Prioritization Platform

NeuraHack 2026 Final. CPU-only. 4 intelligence roles + Policy Fusion + fallback ranker + human-owned case audit + Scenario A–E replay + per-DMA degraded mode + bilingual (EN/BN) evidence-bound explanations + Prometheus observability + Docker Compose + load test. See `docs/ARCHITECTURE.md`, `docs/DATA_NOTE.md`.

## Prerequisites
Docker + Docker Compose (for the documented launch), **or** Python 3.11+ + pip. No GPU. No secrets.

## Launch (one command)
```bash
cd aquapulse-command
# Data_Pack is already at data/Data_Pack (copied from the provided Data_Pack; __MACOSX removed).
docker compose up --build
# -> http://localhost:8000/            operator UI
# -> http://localhost:8000/health      health
# -> http://localhost:8000/metrics     Prometheus
```

## Launch locally (no Docker)
```bash
cd aquapulse-command
python -m venv .venv && source .venv/bin/activate
pip install -r backend/requirements.txt
python -m uvicorn backend.main:app --host 0.0.0.0 --port 8000
```

## Verify health
```bash
curl http://localhost:8000/health
curl http://localhost:8000/api/queue | python -m json.tool | head -60
curl http://localhost:8000/metrics | head
```

## Load test (one meaningful path: GET /api/queue)
```bash
python tests/load_test.py        # p50/p95/p99, throughput, error rate @ concurrency 20, 200 req
```

## Ingest + scenario self-tests (no server)
```bash
python tests/test_ingest.py
```

## Live demo runbook (focus B & C; judge picks one; rehearse both)
1. **Baseline queue:** 4 named roles, visible factors, NRW kL/day band, conflict/degraded/fallback badges, EN/BN evidence-bound alert, case owner/status.
2. **Case workflow:** select top DMA → assign `CREW-N1` → acknowledge → escalate/close; timestamped append-only audit; `GET /api/cases/export`. Only one night crew available.
3. **Scenario B (report flood):** `POST /api/scenarios/b/replay` (or **Replay B**) → TF-IDF dedup + `duplicate_of`, raw vs unique counts, `Signal conflict` banner, lowered confidence, verification-first next step, no over-certainty. Target DMA-DHN-003.
4. **Scenario C (stale pressure):** `POST /api/scenarios/reset` then `POST /api/scenarios/c/replay` (**Reset** + **Replay C**) → per-DMA **degraded_mode**: `DMA-GUL-014` stale, `DMA-MDP-007` offline, `DMA-DHN-003` live; last known readings + original timestamps retained; `stale`/`estimated` flags applied; `delay_minutes`; confidence suppressed; human review; no auto-dispatch.
5. **Scenario A:** replay → billing artifact, not a leak. **Scenario D:** multi-cause. **Scenario E:** WO-8831 closed in audit; owner preserved; metrics normalize; rank refresh.
6. **Resilience:** `POST /api/resilience/toggle-role/{temporal_nrw|hydraulic_stress|citizen_reports|impact_constraints}` (one role down → fuse rest + surface gap + fallback + manual review); `POST /api/resilience/fallback-rank`; `POST /api/ingest/test-invalid` (invalid_ingest.csv rejected + logged + PII redacted); reset restores.
7. **Observability:** `/health`, `/metrics`, structured logs.

## Safe wording (guardrails)
Suspected loss; needs verification; unusual pattern. **No** theft/fraud/illegal-use proof; `illegal_connection_review` is review-only; no automatic billing/service change; no valve control; **no auto-dispatch**; human-owned case; **never show high confidence on stale/missing/conflicting data**. No hard-coded secrets. PII redacted in logs. `ground_truth_tag` for offline validation only.
