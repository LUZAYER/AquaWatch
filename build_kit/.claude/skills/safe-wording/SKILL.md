---
name: safe-wording
description: Enforces the brief's safe-language guardrails in UI strings, API text, alert templates, docs, and demo narration. Use whenever writing or reviewing any user-visible text about losses, reports, or cases.
---
# Safe wording

## Use
suspected loss · needs verification · unusual pattern · recommended next step · confidence (high/medium/low) · review required · data as of / frozen at · "a human decides"

## Never
theft · stealing · fraud · illegal / illegal use · culprit · proof / proven · confirmed leak (before a field result) · definitely / certainly · auto-dispatched · "the system will fix"

## Special cases
- `illegal_connection_review` → display **"Connection review (category only — not a finding)"**.
- A closed case with `leak_repaired` may say "leak repaired (field-confirmed by crew)". Before that: "suspected".
- Reports: say "N reports (M unique)", never "N households affected".
- Stale/offline: always state the data age and that confidence is capped.
- Billing artifact: "pattern consistent with a billing batch; does not rule out a separate loss".

## Check
Run `python -m scripts.lint_wording` (scan `web/src`, `app/explain`, templates, API strings, docs) — zero hits required. Add banned terms to the script, not to ad-hoc greps. The lint script must whitelist its own banned-term list and the `illegal_connection_review` enum value.

## Bangla
Keep the same hedging: সন্দেহভাজন ক্ষতি (suspected loss), যাচাই প্রয়োজন (needs verification), আস্থা উচ্চ/মাঝারি/কম (confidence high/medium/low), সিদ্ধান্ত নেবেন দায়িত্বপ্রাপ্ত কর্মকর্তা (the responsible officer decides).
