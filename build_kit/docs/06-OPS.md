# 06 — Deploy, observe, resilience, load test (15 + 15 pts)

## 1. Deploy (one command)
```bash
cp .env.example .env
docker compose up --build        # app + UI on http://localhost:8000
# optional dashboards
docker compose --profile obs up  # + Prometheus :9090, Grafana :3000
```
- **Prereqs:** Docker 24+, Compose v2, ~1 GB RAM. No GPU, no external network at runtime.
- **Data:** `./Data_Pack` mounted read-only at `/data`; baseline auto-loads on first start (`AUTO_LOAD_BASELINE=1`). Manual: `docker compose exec app python -m app.cli load-baseline`.
- **Confirm health:** `curl localhost:8000/healthz` → `{"status":"ok"}` · `curl localhost:8000/api/version` · open the UI.
- **Config (`.env.example`, no secrets committed):** `DEV_MODE`, `API_TOKEN` (optional), `SEED`, `DB_PATH`, `LOG_LEVEL`, `AUTO_LOAD_BASELINE`.
- `Makefile`: `up · down · test · load · replay-b · replay-c · reset`.
- **Clean-machine test is mandatory** (Phase 7): fresh clone → `docker compose up` → healthy → queue renders.

## 2. Observe
| Signal | Where |
|---|---|
| Liveness / readiness | `/healthz` (process) · `/readyz` (DB reachable, baseline loaded, ≥1 snapshot) |
| Metrics (Prometheus) | `http_request_duration_seconds{route}` · `http_requests_total{route,status}` · `ingest_rows_total{source,result}` · `ingest_rejects_total{reason}` · `role_runtime_seconds{role}` · `role_up{role}` · `fusion_runs_total{mode}` · `fusion_rule_fired_total{rule}` · `case_events_total{action}` · `feed_age_minutes{dma}` · `degraded_dmas` · `snapshot_age_seconds` |
| Logs | JSON lines: `ts, level, event, request_id, dma_id?, case_id?, role?, rule?` — events: `ingest.batch`, `ingest.reject`, `fusion.run`, `rank.refresh`, `case.transition`, `role.down`, `fallback.on` |
| In-app | System tab mirrors the above (no Grafana needed to prove it) |
| Dashboard | one Grafana JSON (provisioned): latency p50/p95, error rate, rejects by reason, role up/down, degraded DMAs, fusion modes |
**PII redaction:** report text is logged as `sha1[:8] + length`; regex-scrub phones/emails; never log raw bodies. Test asserts it.

## 3. Resilience (demo ≥ 1; build all five)
| Fault | Trigger | Expected behavior |
|---|---|---|
| Model/fusion unavailable | `POST /api/dev/fail/fusion` | **fallback ranker**, `mode=fallback`, all `review_required`, banner |
| One role down | `…/fail/hydraulic` (or `temporal`/`citizen`/`impact`) | fuse remaining, `role_gaps`, conf ×0.85/role, gap shown on cards |
| Invalid ingest | `invalid_ingest.csv` | 6 rejected, 0 applied, logged, visible in System tab |
| Low confidence | any item < 0.50 | `review_required`; **no dispatch path exists** that skips a human |
| DB/cache issue | `…/fail/db` | retry ×3 w/ backoff → **cached snapshot, read-only UI**, actions disabled with reason |
| Stale feed (C) | replay C | per-DMA degraded, frozen timestamps, caps (03 F5/F6) |
Recovery: `POST /api/dev/fail/none` restores; queue refreshes; banners clear. Each fault has a pytest.

## 4. Load test (`scripts/loadtest.py` → `docs/LOADTEST.md`)
- **Path:** `GET /api/queue` (the dashboard backend; cached snapshot). Secondary: `POST /api/ingest/dma_metrics` with a 1-row CSV (single writer; report separately).
- **Method:** asyncio + httpx; warm-up 10 s; steps at concurrency **10 / 25 / 50**, 60 s each; fixed seed; same machine as the app (state specs: CPU, RAM, Docker limits).
- **Report:** requests, RPS, **p50 / p95 / p99** latency, error rate, max RSS; plus the same run **during a replay** (ingest + recompute) to show recompute doesn't stall reads.
- **Targets:** error rate 0 %; p95 < 150 ms at 25 concurrent for `/api/queue`. If missed, say so and explain — judges reward honesty over a pretty number.
- Output: markdown table + raw JSON in `docs/loadtest/`. Screenshot of Grafana optional.

## 5. Hygiene
Validate every request body with Pydantic (size limits: 5 MB upload, 2000-char text) · parameterized SQL only · no secrets in repo/images · `.dockerignore` · non-root container user · pinned dependency versions · CORS closed by default · `DEV_MODE` off in the default compose.
Recommended CI (`.github/workflows/ci.yml`): ruff → pytest → `docker compose build` → smoke (`/healthz`, `/api/queue`).

## 6. Required docs from this phase
`README.md` (run, load data, confirm health) · `docs/ARCHITECTURE.md` (diagram from 02) · `docs/LOADTEST.md` · `docs/RESPONSIBLE_DESIGN.md` — human-review boundaries, no auto-dispatch, safe wording, false-positive classes, limitations, what the system will never do.
