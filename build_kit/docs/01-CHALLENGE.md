# 01 — Challenge, distilled

**NSUCEC NeuraHack 2026 Final · Water Loss & Leak Prioritization Command Platform** · 7 h · CPU only · data in `Data_Pack/` · no simulator (you may extend data, documented).

## 1. What must exist
Operator app + backend + **≥3 intelligence roles** + **fusion policy** + ranked queue with visible factors + case workflow with audit + deploy/observe/load-test evidence.
Three tracks: Application · AI/decision intelligence · Deployment & testing.

## 2. Rubric (100) — build and demo to these
| Weight | Dimension | Judged on | Where we meet it |
|---|---|---|---|
| **25** | Intelligence & fusion | ≥3 roles that **all affect rank**; fusion handles conflict; emits `confidence` or `review_required` | `03-INTELLIGENCE` |
| **20** | Operator app & case flow | queue + visible factors; evidence; assign → act → resolve/escalate + audit | `05-UI`, cases |
| **15** | Ingest & scenarios | ≥2 source types; schema validation; invalid rows rejected + logged; **B and C replay correctly**; extended history labelled | `04-DATA` |
| **15** | Resilience & safe behavior | per-DMA degraded mode; fallback ranker; human review; no auto-dispatch; safe wording | `06-OPS §3` |
| **15** | Deploy, observe, load | one-command launch; health/logs/metrics; latency + errors | `06-OPS` |
| **10** | Docs & understanding | architecture, data flow, assumptions, limitations, setup | notes in `docs/` |

## 3. Must-not
Prove illegal use · change billing/service automatically · control valves · show high confidence on stale/missing data · use a single global anomaly score · ship a chatbot unrelated to the queue · notebook-only demo.

## 4. Scenarios (replay files in `Data_Pack/scenarios/`)
| ID | File(s) | Condition | Required behavior |
|---|---|---|---|
| A | `scenario_a_billing_spike/dma_metrics_overlay.csv` — JTR-002, 2025-12-02: metered 612, inflow 462 (apparent loss **−150**), `billing_batch` | Billing spike | Classify **artifact**, not leak; lower loss confidence; next step = meter audit |
| **B** | `scenario_b_report_flood/citizen_reports_burst.csv` (10 reports, DHN-003, 17:00–17:18Z) + flat overlay (18:00Z, night flow 12.4, apparent loss 9.5) | Duplicate flood, stable metrics | Dedup; **verification-first**; low hydraulic confidence; no rank spike |
| **C** | `scenario_c_stale_pressure/pressure_feed_status.json` — GUL-014 **stale** (last live 14:32Z), MDP-007 **offline** (10:05Z), DHN-003 live; global `degraded`; overlay flags only | Stale pressure | **Degraded mode** per DMA; keep last readings + original timestamps; show age; cap confidence |
| D | `scenario_d_combined_stress/dma_metrics_overlay.csv` — MDP-007 12-02 & 12-03 (night flow 24.1/24.3; 12-03 metered 598, inflow 765) | Heat demand + real leak | **Multi-cause** narrative: leak persists, surge is separate |
| E | `scenario_e_case_closure/work_order_update.json` (WO-8831 closed 20:15Z, `leak_repaired`) + `dma_metrics_normalize.csv` (GUL-014 12-02: night flow 18.9) | Closure + recovery | Merge by `wo_id`, **preserve owner**, audit the change, refresh rank, show recovery |

**Prepare B and C. The judge picks one for the live demo; ties → B and C replayed together on the same baseline.** Replays must be idempotent, order-independent, and resettable.

## 5. Data facts that decide design
- **Clock:** starter data is dated **2025-11-28 → 2025-12-01** (evening); scenarios run to 12-03. Use a replay clock `as_of = max ingested timestamp` (settable). Local time = UTC+6.
- **Baselines are tiny** (3 DMAs × 4 days; 5 DMAs × 1 day). You **must** extend history (generated, labelled) and write the data note.
- **Apparent loss** = `inflow_kl − metered_consumption_kl`. Steady when healthy; widens with a leak (GUL-014: 35→72; MDP-007: ~10→~160).
- **Artifact signature:** `billing_batch` raises metered only → apparent loss **negative**. Not a leak (DHN-003 on 11-30: −129).
- **Demand surge:** metered and inflow rise **together**, night flow flat, apparent loss unchanged (MDP-007 on 11-29).
- Night flow < `inflow/24` always. Change is measured **against each DMA's own baseline**, not absolute levels.
- **Pressure:** lower kPa = worse (128 high, 142 medium, 155 low severity). Events, not a continuous series.
- **Crews tonight:** only **CREW-N1** (acoustic, available, ≤2 jobs) · N2 busy · day crews off shift. Capacity is the story.
- **Existing work:** WO-8831 GUL-014 open since 11-18 (≈13 d, SLA 36 h, role `crew_lead_night`) · WO-9012 MDP-007 assigned · WO-9100 DHN-003 · WO-9155 JTR-002.
- **Critical sites:** clinic + school in GUL-014 · clinic DHN-003 · school MDP-007 · hospital JTR-002.

## 6. Deliverables (all 10 required)
1. Working end-to-end app · 2. Setup/deploy instructions · 3. Architecture diagram (ingest → roles → fusion → app → monitoring) · 4. Evidence for ≥3 roles + validation · 5. Operator UI · 6. Data note + responsible-design note · 7. Observability evidence · 8. Resilience demo · 9. Load-test method + results · 10. Live demo ready.
Recommended: automated ingest tests · model/policy version in API · case-audit export · Bangla/Banglish alert sample.

## 7. Traps (judges will notice)
- Wall-clock staleness (everything looks "stale" in 2026). · Overwriting last-known readings on stale. · Treating 10 duplicate reports as 10 signals.
- Trusting the `language` label or `duplicate_of` alone. · Guessing a DMA from "Mirpur" (two DMAs: MDP-007, MDP-019 → flag for review).
- Feeding `ground_truth_tag` into logic. · Coloring DMAs by static thresholds. · Confidence that doesn't move when data degrades.
- `assignee_role` literal string `"null"`. · `data_quality_flags` string vs array. · Partial `holdout_injection.csv` rows needing completion.
- Words like "theft", "proof", "confirmed leak" before field verification. · `illegal_connection_review` shown as a finding (it is a **category only**).
