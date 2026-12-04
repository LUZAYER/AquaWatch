# Validation

- `tests/test_ingest.py` — schema, invalid_ingest 6/6 rejected+logged + PII, pipe flags, literal null, ground_truth strip, 28d synthetic + originals untouched + is_synthetic, Scenario B/C retained timestamps, holdout.
- `tests/test_scenarios.py` — A-E + B/C order independence + ablation + safe.
- `tests/validate.py` — holdout self-test + ground_truth quarantine.
- `scripts/lint_wording.py` — safe-wording lint.
- `python -m pytest` compatible.
