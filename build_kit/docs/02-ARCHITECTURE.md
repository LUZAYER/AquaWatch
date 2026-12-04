# 02 — Architecture

One FastAPI process, one SQLite file, one static UI. Boring on purpose: **clear and demonstrable beats exotic.**

## 1. Data flow
```mermaid
flowchart LR
  subgraph Sources
    S1[dma_metrics CSV]-->IN
    S2[citizen_reports CSV]-->IN
    S3[work_orders CSV / update JSON]-->IN
    S4[pressure_events + feed status]-->IN
    S5[crews, sites, gazetteer, geojson]-->IN
  end
  IN[Ingest<br/>validate · normalize · reject+log] --> DB[(SQLite WAL<br/>raw immutable + overlays + audit)]
  DB --> T[Role 1 Temporal / NRW]
  DB --> H[Role 2 Hydraulic / Stress]
  DB --> C[Role 3 Citizen Reports]
  DB --> I[Role 4 Impact]
  T & H & C & I --> F[Fusion policy<br/>conflict · degrade · confidence]
  F --> R[Ranker + Crew plan]
  R --> X[Explainer<br/>evidence-bound EN/বাংলা]
  X --> API[REST API + cached snapshot]
  API --> UI[Operator UI]
  API --> CASE[Case workflow + audit]
  CASE --> DB
  API & IN & F --> M["metrics · JSON logs · health"]
```
Replay clock `as_of` is a first-class input to every stage.

## 2. Modules (`app/`)
| Module | Responsibility | Never |
|---|---|---|
| `ingest/` | schema-validate, coerce quirks, split flags, route `ground_truth_tag` to `validation_labels`, write `rejects` | mutate raw rows |
| `roles/temporal.py` | baseline, robust-z, CUSUM, apparent loss, artifact/surge classification | read reports |
| `roles/hydraulic.py` | pressure stress, feed staleness, WO age/SLA | invent pressure when stale |
| `roles/citizen.py` | language fix, landmark→DMA, topic, dedup, cluster, virality discount | trust labels blindly |
| `roles/impact.py` | population, critical sites, NRW band, crew feasibility inputs | |
| `fusion/policy.py` | ordered rules from `policy.yaml` → `FusedAssessment` | call models directly |
| `rank/` | score, tie-break, **exact** crew-plan optimizer, fallback ranker | auto-dispatch |
| `cases/` | state machine, ownership, append-only audit (hash-chained), export | skip audit |
| `explain/` | evidence-bound templates EN/বাংলা, alternatives, caveats | free-text LLM claims |
| `obs/` | metrics, structured logs, PII redaction, health, role circuit state | |
| `api/` | routes, snapshot cache, dev fault switches | |

Each role is `run(ctx) -> RoleOutput` with a **2 s timeout** and a circuit flag. Failure ⇒ `RoleOutput(status="down")`, never an exception to the caller.

## 3. Core contracts
```python
RoleOutput = {role, status: ok|degraded|down, version, as_of, signal: 0..1, confidence: 0..1,
              labels: [str], evidence: [EvidenceRef], flags: [str], detail: {...}}
EvidenceRef = {field, value, unit, source, observed_at, age_min, note}
FusedAssessment = {dma_id, loss_signal, confidence, confidence_label: high|medium|low,
                   review_required: bool, degraded: bool, mode: normal|verify_first|degraded|fallback,
                   patterns: [str], explained_away: [str], conflicts: [str], role_gaps: [str],
                   nrw_band_kl_day: [lo, hi] | null, next_step, next_step_crew_type, alternatives: [{action, why_not}],
                   caveats: [str], frozen_as_of: ts|null, policy_version, rules_fired: [id]}
QueueItem = {rank, dma_id, name, score, factors: {loss, stress, reports, impact}, weights,
             fused: FusedAssessment, case: {id, status, owner, sent_to, next_step}|null,
             crew_plan: {crew_id|null, reason}}
```

## 4. Data model (SQLite)
`dma_master` · `dma_metrics(raw, generated bool, batch_id, source)` · `flag_overlays(dma_id, applies_from, flags, source)` ·
`citizen_reports(+ norm_lang, dma_resolved, resolve_method, topic, cluster_id)` · `work_orders` · `pressure_events` · `pressure_sensors(sensor_id, dma_id, feed_status, last_live_at)` ·
`critical_sites` · `crews` · `landmarks` · `cases` · `audit_events(prev_hash, hash)` · `rejects(source, row, reason, ts)` ·
`validation_labels` (quarantine) · `snapshots(ts, json)` · `ingest_batches` · `clock(as_of)`.

**Effective flags** = `row.flags ∪ active overlay flags`. Raw rows are never updated.

## 5. API (minimal surface)
| Method | Path | Notes |
|---|---|---|
| GET | `/healthz` `/readyz` `/metrics` `/api/version` | version = app + policy + role versions |
| GET | `/api/queue` | **load-test path**; cached snapshot, invalidated on ingest/case event |
| GET | `/api/dma/{id}` | series + baseline band + evidence + role outputs |
| GET | `/api/cases` `/api/cases/{id}` | |
| POST | `/api/cases/{id}/{assign\|ack\|start\|escalate\|close}` | body: actor, role, note, crew_id, resolution_code |
| GET | `/api/audit?case_id=` `/api/audit/export?fmt=csv\|json` | |
| GET | `/api/alert/{dma}?lang=en\|bn` | evidence-bound text |
| POST | `/api/ingest/{source}` | CSV or JSON; returns `{accepted, rejected, reasons[]}` |
| POST | `/api/scenarios/{id}/replay` `/api/reset` `/api/clock` | idempotent; `id` ∈ a–e |
| GET | `/api/system` | feeds, roles, ingest log, rejects, versions |
| POST | `/api/dev/fail/{role\|db\|all}` | only if `DEV_MODE=1` |

CLI mirror: `python -m app.cli load-baseline | ingest <file> | replay <a..e> | reset | export-audit`.
Auth: demo header `X-Actor: name:role` (roles: coordinator, crew_lead, analyst). Optional `API_TOKEN` env. Documented as demo-grade.

## 6. Decisions worth stating in the docs
- SQLite over Postgres: single-writer, read-heavy, reproducible; WAL for concurrent reads.
- Rules + stats over deep models: five days of real data cannot support learned models honestly; every number is inspectable.
- Snapshot cache: the queue is computed on write, served on read ⇒ stable latency under load and a cached fallback when the DB hiccups.
- No map tiles: schematic SVG works offline and does not pretend to geographic precision we lack (2 of 8 polygons).
