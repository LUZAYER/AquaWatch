# AquaPulse Command — Water Loss & Leak Prioritization Platform

NeuraHack 2026 Final. CPU-only. 4 intelligence roles + Policy Fusion + deterministic fallback ranker + human-owned case audit + Scenario A–E replay + per-DMA degraded mode + Real Google Maps + bilingual (`EN` / `বাংলা`, English default) evidence-bound explanations + Prometheus observability + Docker Compose + load test.

## Required Deliverables Index
1. **Working end-to-end application**: [backend/main.py](backend/main.py), [backend/intelligence.py](backend/intelligence.py), [backend/ingestion.py](backend/ingestion.py), [backend/models.py](backend/models.py), [backend/auth.py](backend/auth.py), [frontend/index.html](frontend/index.html)
2. **Setup & deployment instructions**: this `README.md`, [docker-compose.yml](docker-compose.yml), [up.sh](up.sh), [down.sh](down.sh), [.env.example](.env.example), [DEMO_CREDENTIALS.md](DEMO_CREDENTIALS.md)
3. **Architecture diagram**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (plus live SVG diagram on `00 Overview` & `/public`)
4. **Intelligence roles & validation**: [backend/intelligence.py](backend/intelligence.py), [docs/VALIDATION.md](docs/VALIDATION.md), [tests/test_scenarios.py](tests/test_scenarios.py), [tests/validate.py](tests/validate.py)
5. **Operator UI**: [frontend/index.html](frontend/index.html) (`00 Overview`, `01 Queue`, `02 Map` with Google Maps/Schematic SVG/3D, `03 Cases`, `04 Reports`, `05 System`)
6. **Data note & responsible design**: [docs/DATA_NOTE.md](docs/DATA_NOTE.md), [docs/RESPONSIBLE_DESIGN.md](docs/RESPONSIBLE_DESIGN.md)
7. **Observability evidence**: `/health`, `/healthz`, `/readyz`, `/metrics` (Prometheus counters & histograms), structured PII-redacted logs
8. **Resilience demonstration**: per-DMA degraded mode (`Scenario C`), role fault switches + `fusion` fallback ranker, `invalid_ingest.csv` 6/6 rejection log, DB read-only fallback
9. **Load-test method & results**: [scripts/loadtest.py](scripts/loadtest.py), [tests/load_test.py](tests/load_test.py), [docs/LOADTEST.md](docs/LOADTEST.md), [docs/LOAD_TEST_RESULTS.md](docs/LOAD_TEST_RESULTS.md)
10. **Live demonstration runbook**: [DEMO_CREDENTIALS.md](DEMO_CREDENTIALS.md) & runbook below

## Prerequisites
Docker + Docker Compose (for the documented launch), **or** Python 3.11+ + pip. No GPU. No hard-coded secrets.

## Launch (one command)
```bash
cd aquapulse-command
# Data_Pack is at data/Data_Pack (schemas, samples, scenarios A-E).
./up.sh --build   # or: docker compose up --build -d
# -> http://localhost:8000/            operator console (lands on 00 Overview homepage)
# -> http://localhost:8000/public      public non-sensitive overview
# -> http://localhost:8000/healthz     health check
# -> http://localhost:8000/metrics     Prometheus metrics
```

## Launch locally (no Docker)
```bash
cd aquapulse-command
python -m venv .venv && source .venv/bin/activate
pip install -r backend/requirements.txt
python -m uvicorn backend.main:app --host 0.0.0.0 --port 8000
```

## Verify health & API
```bash
curl http://localhost:8000/healthz
curl http://localhost:8000/api/public/summary | python -m json.tool
curl http://localhost:8000/metrics | head
# Authenticated queue check (see DEMO_CREDENTIALS.md):
TOKEN=$(curl -s -X POST http://localhost:8000/api/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"owner","password":"Sup3rSecret!"}' | python -c 'import sys,json;print(json.load(sys.stdin)["token"])')
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8000/api/queue | python -m json.tool | head -40
```

## Tests, Validation & Load Test
```bash
python tests/test_ingest.py
python tests/test_scenarios.py
python tests/validate.py
python scripts/lint_wording.py
python tests/load_test.py        # p50/p95/p99, throughput, error rate @ concurrency 20, 200 req
```

## Live demo runbook (focus B & C; judge picks one; rehearse both)
1. **Homepage & Overview (`00 Overview`):** Architecture SVG, Data ETA & telemetry cadence, DMA priority & water-balance charts, EN/বাংলা toggle (English default).
2. **Baseline Queue (`01 Queue`) & Map (`02 Map`):** 4 named roles, visible factors, NRW kL/day band, labeled Night flow vs 28-day baseline chart, real Google Maps with DMA polygons, critical sites, and geocoded citizen reports.
3. **Case Workflow (`03 Cases`):** select top DMA → assign `CREW-N1` → acknowledge → escalate/close with `resolution_code`; timestamped append-only audit; `GET /api/audit/export`.
4. **Scenario B (report flood):** `POST /api/scenarios/b/replay` → TF-IDF + `duplicate_of` dedup, gazetteer mapping, raw vs unique counts (`11 -> 7`), `Signal conflict` banner, lowered confidence (`<= 0.48`), verification-first next step. Target `DMA-DHN-003`.
5. **Scenario C (stale pressure):** `POST /api/scenarios/reset` then `POST /api/scenarios/c/replay` → per-DMA `degraded_mode`: `DMA-GUL-014` stale, `DMA-MDP-007` offline, `DMA-DHN-003` live; last known readings + original timestamps retained; `stale`/`estimated` flags; `delay_minutes`; confidence suppressed; human review.
6. **Scenarios A, D, E:** `A` (`billing_artifact`, negative apparent loss, not a leak); `D` (`heat_demand_plus_leak` multi-cause); `E` (`WO-8831` closed in audit, owner preserved, metrics normalize, rank refresh).
7. **Resilience:** `POST /api/resilience/toggle-role/{temporal_nrw|hydraulic_stress|citizen_reports|impact_constraints|fusion}` (role down → fuse remaining + surface gap; fusion down → fallback ranker + manual review); `POST /api/ingest/test-invalid` (`invalid_ingest.csv` 6/6 rejected + logged + PII redacted).

## Safe wording (guardrails)
Suspected loss; needs verification; unusual pattern. **No** theft/fraud/illegal-use proof; `illegal_connection_review` is review-only; no automatic billing/service change; no valve control; **no auto-dispatch**; human-owned case; **never show high confidence on stale/missing/conflicting data**. No hard-coded secrets. PII redacted in logs. `ground_truth_tag` for offline validation only.
