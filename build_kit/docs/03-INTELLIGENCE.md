# 03 — Intelligence: four roles + fusion

All four roles feed **one** fusion + ranking outcome. Each is a named module, shown in the UI as a role card, and moves the rank.
Not allowed: one global anomaly score · decorative models · LLM text without evidence.

## 1. Role 1 — Temporal / NRW anomaly (`roles/temporal.py`)
**Inputs:** `dma_metrics` (raw + generated history), effective flags. **Techniques:** robust baseline (median/MAD), one-sided CUSUM, apparent-loss tracking, co-movement rules.
1. **Baseline** per DMA: median + MAD over the generated 28 d window, anchored to starter rows. Exclude `billing_batch`/surge days. **Freeze** the baseline while an anomaly is active so a leak is never absorbed.
2. **Night-flow uplift:** `z = (night − med) / (1.4826·MAD)`; `s_z = 1 − exp(−max(0, z−2)/3)`. CUSUM (k=0.5σ, h=4σ) catches slow drift (GUL-014's week-long creep). `signal = max(s_z, s_cusum)`.
3. **Apparent loss** `AL = inflow − metered`; compare to its own baseline (`AL/AL_base`, `AL − AL_base`).
4. **Classify** (this is the false-positive control):
| Pattern | Signature | Effect |
|---|---|---|
| `NIGHT_FLOW_UPLIFT` | night z high, AL widening | physical-loss signal ↑ |
| `BILLING_ARTIFACT` | metered ↑, inflow flat, **AL negative**, night flat | explained away: loss signal ×0.1 |
| `DEMAND_SURGE` | metered **and** inflow ↑ together, AL ≈ baseline, night flat | explained away; no loss signal |
| `LEAK_PLUS_SURGE` | night uplift persists **and** surge co-movement | multi-cause (Scenario D) |
5. **NRW band (kL/day):** two independent estimators — `(night − base)·24` and `AL − AL_base`. Band = `[min, max]`; one estimator only ⇒ ±25 %. Widen when flags are `estimated|stale`. Wide band = honesty.
6. **Confidence:** `baseline_factor` — generated-only baseline caps at 0.75; <14 d ⇒ `baseline_short`.

## 2. Role 2 — Hydraulic / stress (`roles/hydraulic.py`)
**Inputs:** `pressure_events`, `pressure_sensors`, `work_orders`. **Technique:** hybrid rules + weights (in `policy.yaml`).
- **Pressure stress:** lower kPa = worse; severity map high=1.0, medium=0.6, low=0.3; ongoing (`ts_end` null) +0.15; recency decay half-life 24 h.
- **Backlog / SLA:** `age_days` (saturate at 14 d), `sla_hours_remaining` (≤24 h urgent; ≤0 breached), `priority_hint`, status. Open + aged = backlog pressure.
- **Feed health:** `age = as_of − last_live_at`. `live` → ×1.0 · `stale` → ×0.5 and **freeze** (reuse last-good, stamp `frozen_as_of`, never extrapolate) · `offline` → role output **down for pressure** (gap surfaced).
- Pressure-vs-demand: low pressure with normal inflow = supply issue; low pressure with night-flow uplift = loss-consistent.

## 3. Role 3 — Citizen reports (`roles/citizen.py`)
**Techniques:** normalization, script/lexicon language ID, gazetteer + geometry matching, char n-gram TF-IDF, topic lexicon, clustering.
1. **Normalize:** NFKC, Bangla→ASCII digits, strip punctuation, lowercase.
2. **Language:** Bengali-block ratio + Banglish lexicon (`pani, nai, kom, chap, asche na, bondho`…). Override wrong labels (RPT-1010, RPT-1020 are Banglish labelled `en`). Store `norm_lang`.
3. **Place → DMA** (first hit wins, record `resolve_method`): consistent `dma_id_hint` → gazetteer alias on normalized text/`landmark` → `lat/lon` (point-in-polygon, else nearest centroid ≤ 1.5 km) → **`needs_review`**. Ambiguous text ("Mirpur" alone: MDP-007 vs MDP-019) is **flagged, not guessed**.
4. **Topic:** `no_water | low_pressure | drainage | quality | visible_leak | other`. `জলাবদ্ধতা` (waterlogging) is **drainage**, not supply — RPT-B-0006 mixes both ⇒ half weight, flagged ambiguous.
5. **Dedup:** trust `duplicate_of` but verify; else same DMA + same topic + ≤60 min and (char-ngram cosine ≥ 0.8 **or** exact normalized text). Cross-language (bn "পানি নেই" ↔ en "no water") joins via topic + DMA + ≤10 min.
6. **Cluster** = DMA × topic × time window. Output `n_raw`, `n_unique`, channel mix, window, language mix.
7. **Viral discount:** channel weight `call_center 1.0 · ward_booth 1.0 · app 0.8 · social 0.4`; duplicates add 0 after the first; effective count is **sub-linear** (`log1p`). `virality = social_share × duplicate_ratio × burst_rate`. Compare to the DMA's usual report rate.
8. **Reports alone never raise hydraulic confidence.**

## 4. Role 4 — Impact ranker (`roles/impact.py`)
**Technique:** multi-criteria score with constraints (sklearn-free; transparent).
`impact = 0.35·pop_norm + 0.35·critical_site + 0.30·nrw_norm`
- `critical_site`: hospital 1.0 · clinic 0.8 · school 0.6 · other 0.3; +0.2 if within 400 m of the cluster/DMA centroid (haversine); cap 1.
- `pop_norm`, `nrw_norm`: min-max across current DMAs. Output also `why` (e.g. "clinic ≈ 380 m; 42 k people").
- **Constraint outputs** for the crew plan: required `crew_type` per next step (see §6).

## 5. Fusion policy (`fusion/policy.py` — the dedicated policy layer)
Ordered, deterministic, logged (`rules_fired`). Emits `confidence`, `confidence_label`, `review_required`, `mode`.

| Rule | If | Then |
|---|---|---|
| F1 Artifact veto | `BILLING_ARTIFACT` clean signature | loss ×0.1; next = meter audit; note "does not rule out a separate leak" if WO/reports exist |
| F2 Surge split | `DEMAND_SURGE` | no loss signal; if night uplift also persists → `LEAK_PLUS_SURGE` narrative |
| F3 Reports-without-SCADA | report cluster high **and** night z low **and** AL normal | `mode=verify_first`; hydraulic conf ≤ 0.35; conf ≤ 0.35; review required |
| F4 Agreement | independent families agreeing: *metrics*, *pressure/WO*, *reports* | base conf 0 → 0.20 · 1 → 0.45 · 2 → 0.70 · 3 → 0.85 |
| F5 Stale feed | pressure `stale` or flags `stale\|estimated` | conf ≤ 0.60; `degraded`; freeze + stamp |
| F6 Offline feed | `offline` | pressure role **down**; conf ≤ 0.40; gap surfaced; review required |
| F7 Conflict | a strong family and a flat family disagree | `conflicts[]` filled; conf ×0.7; widen band; review required |
| F8 Short/synthetic baseline | `baseline_short` or generated-only | conf ≤ 0.75; caveat shown |
| F9 Role down | any role `down` | fuse the rest; list in `role_gaps`; conf ×0.85 per missing role; review required |
| F10 Human gate | **always** | `auto_dispatch=false`; `review_required` if conf < 0.50 or conflict or degraded or reports-only |

Labels: **high ≥ 0.70 · medium 0.45–0.69 · low < 0.45.** Show label **and** number.
Confidence must visibly **move** when data degrades — this is demoed in Scenario C.

## 6. Ranking and crew plan
`score = 100 × (0.35·Loss + 0.20·Stress + 0.15·Reports + 0.30·Impact)` — `Loss` is the **post-fusion** signal; `Stress` = pressure + backlog/SLA; `Reports` = discounted cluster signal. Weights live in `policy.yaml`, are shown in the UI, and each factor traces to a role.
Tie-break: SLA remaining ↑ → population ↓ → `dma_id`.

**Next-step ladder (safe → invasive; never skip):**
| Situation | Next step | Crew type |
|---|---|---|
| Artifact | Meter audit / billing check | `meter_audit` |
| Reports-only | **Verify** (call-back, spot pressure check) | `pressure_survey` |
| Multi-signal physical suspicion | **Acoustic survey** before any excavation | `acoustic_survey` |
| Pressure stress, flat night flow | Pressure survey | `pressure_survey` |
| Feed stale/offline, unclear | Restore/verify feed; DMA review | none (ops task) |
| Acoustic-confirmed | Repair decision (human) | `excavation_repair` |

**Crew plan** (exact, brute force — ≤8 DMAs): maximize Σ score subject to `status=available`, `as_of ∈ [shift_start, shift_end]`, `jobs ≤ max_jobs_per_shift`, crew type match; tie-break by `base_zone_code`. Output `crew_id` or `waiting — no crew (reason)`. Never dispatches.
Tonight's shape: N1 available, ≤2 jobs → the plan shows two assigned, the rest waiting. **That trade-off is the demo.** Compute it; do not hard-code it.

**Alternatives considered** (rule-generated per item): e.g. "Excavate now — not advised: location unverified" · "Defer to day shift — not advised: SLA 36 h, clinic in DMA" · "Send N1 elsewhere — considered: larger NRW band, already owned by zone engineer".

## 7. Fallbacks
- **Fusion/model fault:** `fallback_ranker = 0.5·priority_hint + 0.3·SLA_urgency + 0.2·night_ratio_capped`; `mode=fallback`; every item `review_required`; banner in UI.
- **Role down / timeout:** fuse the rest (F9).
- **DB fault:** serve last snapshot, read-only, with its timestamp.

## 8. Explanation (evidence-bound)
Template sentences, each referencing `EvidenceRef`s. Optional LLM is **off by default**; if enabled it may only rephrase templates and must keep the refs. Anything not from a metric is labelled **generic guidance**.
Bangla alert template (fill from evidence; hours/counts/percent/delay/confidence):
```
{landmark} এলাকায় গত {hours} ঘণ্টায় পানির চাপ কম থাকার {n}টি অভিযোগ এসেছে।
{dma_id}-এ রাতের প্রবাহ স্বাভাবিকের চেয়ে {pct}% বেশি — সন্দেহভাজন ক্ষতি, যাচাই প্রয়োজন।
চাপ মাপার সেন্সরের তথ্য {delay} মিনিট দেরিতে আসছে, তাই এই মূল্যায়নের ওপর আস্থা {conf_bn}।
পরবর্তী নিরাপদ পদক্ষেপ: {next_bn}। সিদ্ধান্ত নেবেন দায়িত্বপ্রাপ্ত কর্মকর্তা।
```
`conf_bn`: উচ্চ / মাঝারি / কম. Omit the delay sentence when the feed is live. Also emit a Banglish variant if time allows.

## 9. Validation (`tests/validate.py` → `docs/VALIDATION.md`)
- **Generator-labelled injections** (our own labels): leak onsets, billing artifacts, heat surges across 8 DMAs × 28 d → detection delay, false-positive rate per pattern.
- **Pack self-test:** `holdout_injection.csv` — BRD-005 (+night flow) must alert; UTT-011 (negative control) must not. Complete the partial row by carrying forward metered/inflow, flagged `estimated`.
- **Pack tags offline only:** compare outputs to `ground_truth_tag` (GUL onset, DHN artifact, MDP surge→leak). Report as a table with honest misses.
- **Ablation:** rank with each role removed → show each role changes the order (proves "all roles affect rank").

## 10. `app/policy.yaml` (canonical defaults — tune only via this file)
```yaml
version: "1.0.0"
weights: {loss: 0.35, stress: 0.20, reports: 0.15, impact: 0.30}
temporal: {z_floor: 2, z_scale: 3, cusum_k: 0.5, cusum_h: 4, baseline_days: 28, generated_baseline_cap: 0.75}
hydraulic: {sev: {high: 1.0, medium: 0.6, low: 0.3}, ongoing_bonus: 0.15, half_life_h: 24, age_sat_days: 14, sla_urgent_h: 24, stale_mult: 0.5}
citizen: {channel_w: {call_center: 1.0, ward_booth: 1.0, app: 0.8, social: 0.4}, dedup_cos: 0.8, dedup_min: 60, xlang_min: 10, nearest_km: 1.5}
impact: {site_w: {hospital: 1.0, clinic: 0.8, school: 0.6, other: 0.3}, near_m: 400, near_bonus: 0.2, mix: {pop: 0.35, site: 0.35, nrw: 0.30}}
fusion:
  base_conf: {0: 0.20, 1: 0.45, 2: 0.70, 3: 0.85}
  caps: {reports_only: 0.35, stale: 0.60, offline: 0.40, short_baseline: 0.75}
  conflict_mult: 0.7
  role_down_mult: 0.85
  labels: {high: 0.70, medium: 0.45}
  review_below: 0.50
  artifact_loss_mult: 0.1
crew: {zone_tiebreak: true}
```
