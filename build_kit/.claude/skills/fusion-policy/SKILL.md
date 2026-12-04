---
name: fusion-policy
description: Rules for editing or reasoning about the fusion layer — how role outputs combine, how conflicts and stale data lower confidence, and when review is required. Use when changing scores, confidence, policy.yaml, or explanations of why an item ranks where it does.
---
# Fusion policy

Canonical spec: `docs/03-INTELLIGENCE.md §5`. Config: `app/policy.yaml`.

## Mental model
Four roles → **families of evidence**: *metrics* (temporal), *pressure/WO* (hydraulic), *reports* (citizen); *impact* scales importance, not truth.
Confidence comes from **independent agreement**, then is **capped** by data quality and **reduced** by conflict.

## Procedure for any change
1. State which rule (F1–F10) the change affects. Prefer editing `policy.yaml` over code.
2. Check the invariants:
   - Reports alone ⇒ conf ≤ 0.35, `verify_first`, `review_required`.
   - Stale ⇒ ≤ 0.60 and frozen; offline ⇒ pressure role down, ≤ 0.40.
   - Artifact / surge are *explained away*, but never claim "no leak" — say "does not rule out".
   - Conflict ⇒ ×0.7, `conflicts[]` filled, band widened.
   - `auto_dispatch` is always false; `review_required` if conf < 0.50, conflict, degraded, or reports-only.
3. Confidence must **visibly move** when inputs degrade. Add/adjust a test that proves it.
4. Re-run ablation: every role must still change the order.
5. Bump `policy.version`; it appears in `/api/version` and the UI header.

## Explanation contract
Each sentence ← `EvidenceRef(s)`. List `rules_fired`. Always include `alternatives`, `caveats`, and "human decides". Unsourced text is labelled *generic guidance*.

## Don'ts
Single global anomaly score · learned weights from `ground_truth_tag` · extrapolating stale data · hiding a role gap · confidence from a lone source.
