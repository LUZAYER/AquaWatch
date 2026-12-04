# CLAUDE.md — AquaWatch (NeuraHack 2026 Final)

You are building a **decision-support platform for a city water utility control room**. It ranks what to investigate
first when crews are limited, fuses imperfect signals, supports human case ownership, and stays honest when data is
late, missing, or contradictory. **7 hours. CPU only. No simulator. Data in `Data_Pack/`.**

Read in this order: `docs/01-CHALLENGE.md` → `02-ARCHITECTURE.md` → `03-INTELLIGENCE.md` → `04-DATA.md` → `05-UI.md` → `06-OPS.md` → `07-DEMO.md`.

## Product in one sentence
> Help a coordinator choose the next crew safely, with evidence, while the system is still running.

## Hard rules (violating any one is a failure)
1. **Never** auto-dispatch, change billing/service, control valves, or issue theft/fraud/illegal-use verdicts. Humans decide; the system recommends.
2. **Never** show high confidence on stale, missing, estimated, or conflicting data. Staleness is computed against the **replay clock `as_of`**, never wall-clock (data is dated 2025-12; today is not).
3. `ground_truth_tag` is **quarantined**: stored in `validation_labels`, used only by `tests/validate.py`. Never a feature, rule input, or UI field.
4. Every alert/recommendation carries **evidence refs** (field, value, source, observed_at). Explanation text is template-bound to stored metrics. Nothing invented.
5. Raw observations are **immutable**. Overlays, flags, and merges are separate records. Generated rows are labelled `generated=true`.
6. Invalid ingest is **rejected and logged** with a reason — never silently dropped, never partially applied.
7. Safe wording only: *suspected loss, needs verification, unusual pattern*. See `.claude/skills/safe-wording`.
8. No hard-coded secrets. Config via env (`.env.example`). Redact PII in logs. Synthetic IDs only.
9. A failed role/model never takes the platform down: fuse remaining roles, surface the gap, fall back, flag review.

## Stack (fixed — do not re-debate)
- **Backend:** Python 3.11, FastAPI, Pydantic v2, SQLite (WAL), pandas/numpy/scikit-learn/scipy. One process.
- **Frontend:** React + Vite + TypeScript, plain CSS variables, hand-rolled SVG (sparkline, map). No UI kit, no chart lib, no map tiles, no CDN fonts.
- **Ops:** `docker compose up` → everything on `:8000`. Optional `--profile obs` adds Prometheus + Grafana.
- **Tests:** pytest + `scripts/loadtest.py` (asyncio/httpx).
- **Languages:** UI English-first; Bangla alert text everywhere an alert is shown (toggle EN/বাংলা).

## Repo layout
```
app/{ingest,roles,fusion,rank,cases,explain,obs,api}/   policy.yaml   cli.py
web/                      # Vite app, built into app/static
scripts/{loadtest.py,gen_history.py,replay.py}
tests/                    # scenario acceptance + unit
docs/                     # this kit + DATA_NOTE.md, RESPONSIBLE_DESIGN.md, LOADTEST.md, VALIDATION.md
docker-compose.yml  Dockerfile  .env.example  Makefile
```

## Phases (time-boxed; commit at the end of each)
| # | Time | Deliver | Gate |
|---|---|---|---|
| 0 | 0:00–0:30 | Skeleton: compose, `/healthz`, DB, baseline autoload, `as_of` clock | `docker compose up` → healthz ok |
| 1 | 0:30–1:30 | Ingest + validation + reject log + history generator + DATA_NOTE | 6/6 invalid rows rejected |
| 2 | 1:30–3:00 | 4 roles + fusion + ranker + crew plan → `/api/queue` | vertical slice returns ranked JSON |
| 3 | 3:00–4:30 | UI: queue, evidence panel, cases, audit, system page | one case flows assign→close in UI |
| 4 | 4:30–5:15 | Scenarios A–E replay; harden **B and C** | `07-DEMO` acceptance tests green |
| 5 | 5:15–6:00 | Metrics, logs, resilience switches, load test | `docs/LOADTEST.md` filled |
| 6 | 6:00–6:45 | Architecture diagram, notes, demo rehearsal (B+C together) | checklist all ticked |
| 7 | 6:45–7:00 | Clean-machine run, freeze | no new features |

**Cut order if behind:** Grafana → map → Bangla polish → Banglish. **Never cut:** fusion, B, C, case audit, reject log, load test.

## Working agreements
- Vertical slices over layers. Always keep `main` runnable.
- Policy numbers live in `app/policy.yaml` (versioned, shown in the API and UI). No magic numbers in code.
- Every behavior in `docs/07-DEMO.md` has a test. Run `make test` before each commit.
- Prefer deletion over addition: if a feature is not in the rubric or the brief, do not build it.
- When the brief is ambiguous, choose the **safer** interpretation and write it in `docs/DATA_NOTE.md` or `RESPONSIBLE_DESIGN.md`.

## Definition of done
`docs/07-DEMO.md` pre-demo checklist fully ticked, plus all 10 deliverables in `docs/01-CHALLENGE.md §6` exist and are linked from the root `README.md`.

## Delegation
Use sub-agents in `.claude/agents/`: `ingest-engineer`, `intelligence-engineer`, `ui-engineer`, `ops-engineer`, `qa-auditor`.
Run `qa-auditor` at the end of every phase. Skills in `.claude/skills/` are loaded on demand.
