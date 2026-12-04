# 07 — Acceptance tests, demo script, pre-demo checklist

## 1. Scenario acceptance tests (`tests/test_scenarios.py`)
Baseline = starter data + generated history, `as_of` = 2025-12-01 evening. Each test starts from `reset`.

| Test | Action | Must hold |
|---|---|---|
| **Baseline** | load | GUL-014 `NIGHT_FLOW_UPLIFT` (+≈18 %); MDP-007 leak signal strong; DHN-003 no loss signal; ≥2 patterns across DMAs; every item has factors + confidence; crew plan uses only CREW-N1, ≤2 jobs |
| **Invalid ingest** | `invalid_ingest.csv` | 0 accepted · 6 rejected · reasons ∈ {NEGATIVE_VALUE, BAD_TIMESTAMP, UNKNOWN_DMA, BAD_FLAG, BAD_NUMBER, MISSING_DMA} · logged · queue unchanged |
| **A** billing | replay A | JTR-002 labelled `BILLING_ARTIFACT`; loss signal ≈ 0; next step = meter audit; **not** ranked as a leak; WO-9155 still shown with caveat |
| **B** report flood | replay B | 10 raw → fewer unique (≥4 `duplicate_of` honored + inferred); DHN-003 `mode=verify_first`; `confidence_label=low`; `review_required`; Loss factor ≈ 0; hydraulic confidence ≤ 0.35; DHN-003 **ranks below any DMA with ≥2 agreeing independent signals**; `RPT-B-0006` flagged ambiguous (drainage); next step = verify, not acoustic/excavation |
| **C** stale pressure | replay C | GUL-014 `degraded` (stale+estimated), MDP-007 `degraded` (offline), DHN-003 normal; **last-known values and original `ts` unchanged**; frozen-as-of 14:32Z / 10:05Z shown with age vs `as_of`; GUL confidence ≤ 0.60 (≈ medium); MDP ≤ 0.40 + pressure role gap; global banner "Degraded"; no item shows *high* on stale data |
| **B + C together** | replay B then C, and C then B | identical final state either way; DHN-003 verify-first **with live pressure** (stronger "no hydraulic corroboration" note); GUL/MDP degraded |
| **D** combined | replay D | MDP-007 `LEAK_PLUS_SURGE`; narrative says leak persists (night flow ≈ 24 kL/h vs ≈ 15 baseline) **and** surge on 12-03 is separate (metered & inflow rose together, AL ≈ unchanged); band reflects leak, not the surge |
| **E** closure | replay E | WO-8831 `closed`, `closed_at`, `resolution_code=leak_repaired`, notes merged; **`assignee_role=crew_lead_night` preserved**; audit row `open→closed` by `system:ingest`; new 12-02 observation ingested; GUL-014 rank drops; status "Recovered — provisional" |
| **Case flow** | UI/API | WO-8831 case: coordinator assigns CREW-N1 → crew lead acknowledges → starts → resolves; audit shows 4 rows, hash chain verifies; export works |
| **Idempotency** | replay B twice | second run `duplicate_batch`, no state change |
| **Resilience** | each fault in 06 §3 | behaviors as specified; recovery clears banners |
| **Ablation** | remove each role | rank order changes for each of the 4 roles (all roles matter) |
| **Wording lint** | scan UI strings + templates + API text | zero banned terms |
| **PII** | scan logs | no raw report text |
| **Validation** | `holdout_injection.csv` | BRD-005 alerts; UTT-011 does not |

## 2. Demo script (6–7 min). Prepare **B and C**; the judge picks one — be ready for both, and both together.
**0. Open (30 s)** — "Control room, one night crew free. System as of 18:00Z (00:00 local). Queue ranks by loss signal, stress, reports, impact. Everything on screen has a source and an age."
**1. Baseline tour (60 s)** — Select GUL-014: factors, four role cards, evidence (+18 % night flow, WO-8831 ≈ 13 d, clinic nearby), NRW band, alternatives, "Human decides". Show the capacity strip: **1 crew, 2 jobs**.
**2. Case ownership (60 s)** — As Coordinator: assign CREW-N1 → switch to Crew lead: acknowledge → start. Point at *sent to / owner / next step / status* and the audit timeline.
**3a. Scenario B (90 s)** — Replay B. "10 reports in 18 minutes." Show **10 raw → N unique**, social-heavy channel mix, `জলাবদ্ধতা` item flagged. DHN-003 gets **Verify first**, low confidence, review required — *rank does not spike*, hydraulic confidence is lowered because metrics are flat. Open the Fusion rule `F3`.
**3b. Scenario C (90 s)** — Replay C. Banner turns Degraded. GUL-014 shows *frozen 14:32Z · 3 h 28 m*, confidence drops to medium with the number; MDP-007 offline → pressure role gap, low. DHN-003 still live. Show System tab feed table and that last-known readings keep their original timestamps. Switch to **বাংলা alert**.
**3c. If tied → B + C together (60 s)** — same baseline; DHN verify-first *with live pressure*, GUL/MDP degraded.
**4. Resilience (45 s)** — Fail `hydraulic` role → gap shown, rank continues; Fail `fusion` → fallback banner, all review-required; ingest `invalid_ingest.csv` → 6 rejects with reasons.
**5. Recover (45 s)** — Replay E: WO-8831 closed, owner preserved, audit row, GUL-014 drops to *Recovered — provisional*.
**6. Proof (45 s)** — `docker compose up` one-liner on screen, `/metrics`, JSON logs, `docs/LOADTEST.md` p50/p95/p99 + errors.
**Close (15 s)** — "Suspected loss, needs verification. A human assigns, a human closes."

**Rehearse:** run the whole script twice from `reset`; time it; prepare answers for: *why rules over deep models?* (5 days of data) · *how is a viral post handled?* (channel weight, dedup, F3) · *what if SCADA lies?* (F7 conflict, review) · *what will it never do?* (dispatch, billing, verdicts).

## 3. Pre-demo checklist (from the brief)
- [ ] ≥2 ingest source types operational
- [ ] ≥3 intelligence roles named and demonstrated (4 here)
- [ ] Fusion policy shown on conflicting / multi-role signals
- [ ] Ranked queue with visible factors
- [ ] ≥2 risk pattern types with evidence
- [ ] Case: owner, status, ≥1 transition
- [ ] Stale/missing data handled safely (**rehearse C**)
- [ ] Report flood without over-certainty (**rehearse B**)
- [ ] Deploy steps work on a clean machine
- [ ] Architecture diagram + load-test results (latency, errors)
- [ ] Operator-facing application (not notebook-only)
- [ ] Safe language; no theft-proof claims
- [ ] Resilience and load-test evidence ready to show live

## 4. Evidence folder (`docs/evidence/`)
Screenshots: queue · evidence panel · B · C · degraded banner · case audit · System tab · rejects · Grafana. Plus `LOADTEST.md`, `VALIDATION.md`, `DATA_NOTE.md`, `RESPONSIBLE_DESIGN.md`, audit export sample, ablation table.
