---
name: scenario-replay
description: Replay, reset, and verify NeuraHack scenarios A–E (and B+C together) against the platform. Use when ingesting scenario files, rehearsing the demo, or checking that a change did not break scenario behavior.
---
# Scenario replay

## Commands
```bash
python -m app.cli reset                 # baseline + generated history, as_of = 2025-12-01 evening
python -m app.cli replay b              # also: a c d e
python -m app.cli replay b && python -m app.cli replay c     # tie-break demo; reverse order must match
curl -X POST localhost:8000/api/scenarios/c/replay           # same via API
make replay-b replay-c
```

## Per-scenario checklist (verify on `/api/queue` + `/api/dma/{id}`)
| ID | Look for |
|---|---|
| A | JTR-002 `BILLING_ARTIFACT`, AL −150, loss ≈ 0, next = meter audit |
| **B** | DHN-003: 10 raw → N unique · `verify_first` · conf label low · `review_required` · Loss ≈ 0 · no rank spike · RPT-B-0006 ambiguous |
| **C** | GUL-014 stale+estimated (frozen 14:32Z), MDP-007 offline (10:05Z), DHN-003 live · caps 0.60 / 0.40 · original `ts` + values intact · global Degraded |
| D | MDP-007 `LEAK_PLUS_SURGE`; leak persists; surge separate |
| E | WO-8831 closed, owner `crew_lead_night` preserved, audit row, new 12-02 obs, GUL-014 recovered (provisional) |

## Rules
- Replays are **idempotent** (`duplicate_batch` on repeat) and **order-independent**.
- Staleness uses `as_of`, never wall-clock.
- Scenario C is **flags only**: keep last-known readings and original timestamps; overlay `ts` = when flags apply.
- After any replay, the queue snapshot must refresh and an audit/log event must exist.
- If a check fails, fix the cause in ingest/roles/fusion — never special-case a scenario ID in code.
