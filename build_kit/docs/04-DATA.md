# 04 — Data: ingest, quirks, history, data note

## 1. Sources (≥2 required; we ingest all)
| Source | File | Notes |
|---|---|---|
| DMA metrics | `samples/dma_metrics.csv` + scenario overlays | daily rows at `T00:00Z`; intraday overlay = point-in-time check |
| Citizen reports | `samples/citizen_reports.csv`, `scenarios/b/*burst.csv` | BN / EN / Banglish |
| Work orders | `samples/work_orders.csv`, `scenarios/e/work_order_update.json` | update merges by `wo_id` |
| Pressure | `samples/pressure_events.csv`, `scenarios/c/pressure_feed_status.json` | events + sensor feed status |
| Reference | `dma_master`, `critical_sites`, `crews`, `landmark_gazetteer`, `dma_boundaries.geojson` | boundaries cover 2 of 8 DMAs |
| Test only | `invalid_ingest.csv`, `holdout_injection.csv` | separate paths, never in baseline |

Baseline load order: master → sites/crews/gazetteer/geojson → metrics → work orders → pressure events → reports. Then generate history. Then compute.

## 2. Validation (reject + log, never silent)
Per row, in this order; first failure rejects the row with a stable reason code, recorded in `rejects` and logged as JSON.
| Code | Rule |
|---|---|
| `MISSING_DMA` | `dma_id` empty |
| `BAD_DMA_FORMAT` | not `^DMA-[A-Z]{3}-[0-9]{3}$` |
| `UNKNOWN_DMA` | not in `dma_master` (e.g. `DMA-XXX-999`) |
| `BAD_TIMESTAMP` | not ISO-8601 UTC `Z` (e.g. `not-a-timestamp`) |
| `BAD_NUMBER` | non-numeric (e.g. `abc`) |
| `NEGATIVE_VALUE` | metered / night flow / inflow < 0 (e.g. −50) |
| `BAD_FLAG` | token not in `ok, estimated, stale, interpolated, billing_batch` |
| `PHYSICS` | `night_flow_kl_h ≥ inflow_kl/24` (README invariant) — reject as suspect |
| `BAD_ENUM` / `TOO_LONG` | enums per schema; report `text` ≤ 2000 |
**`invalid_ingest.csv` → 0 accepted, 6 rejected, six distinct reasons.** Test asserts it. Response body lists them; UI System page shows them.

## 3. Quirks → handling
| Quirk | Handling |
|---|---|
| `data_quality_flags` string vs array | split on `\|` → array; unknown token → `BAD_FLAG` |
| `assignee_role` = literal `null` | coerce to `None` |
| `duplicate_of` partial | verify + infer the rest (03 §3.5) |
| `language` label unreliable | detect, store `norm_lang`, keep original |
| Missing `dma_id_hint` / lat / lon | resolve via gazetteer/geometry, else `needs_review` |
| Scenario C overlay = flags only | **keep last-known values and original `ts`**; store in `flag_overlays` (`applies_from` = overlay `ts`) |
| `billing_batch` negative AL | artifact signature, not an error |
| `ground_truth_tag` | → `validation_labels`; absent from every feature table |
| Holdout rows partial | complete: carry-forward metered/inflow, flag `estimated`, mark `source=holdout` |
| Overlay carries same-day night flow | store as observation with its `ts`; do not duplicate the day's row |

## 4. Idempotency and replay
Every ingest gets `batch_id` (content hash). Re-ingesting the same file is a no-op that returns `duplicate_batch`. `POST /api/reset` restores baseline + generated history. `as_of = max(ts)` of accepted events, overridable via `/api/clock`. Scenarios are order-independent; **B then C and C then B give the same final state.**

## 5. Scenario E (merge, don't replace)
`WO-8831`: set `status=closed`, `closed_at`, `resolution_code=leak_repaired`, `notes`; **preserve** `assignee_role=crew_lead_night`, `opened_at`, `priority_hint`. Write an `audit_events` row (`actor=system:ingest`, `from=open → to=closed`, payload = fields changed). Ingest `dma_metrics_normalize.csv` as a **new observation** (12-02, night flow 18.9). Recompute; GUL-014 enters **Recovered — monitoring** (provisional until ≥3 normal days; 1 observation = "provisional").

## 6. History generator (`scripts/gen_history.py`) — required
- **28 days** before each DMA's first original row; seeded RNG (`SEED` env, default 2026); weekly seasonality ±3 %, noise ≈ 2–3 %.
- Calibrate each DMA's baseline to its starter rows (GUL night flow ≈ 18.2 kL/h ⇒ 12-01 value 21.5 = **+18 %**; MDP ≈ 15.0; DHN ≈ 12.4; others from their single row).
- Metered/inflow consistent with a healthy AL (GUL ≈ 35, DHN ≈ 10, MDP ≈ 10, JTR ≈ 15…).
- **Do not** put leaks inside the baseline window. Generate **labelled validation episodes separately** (`validation_episodes` table or `data/val_*.csv`): leak onsets, billing batches, heat surges, report bursts.
- Every generated row: `generated=true`, `source=gen_history`, `flags=ok`, never overwriting originals.
- Optional: citizen-report background rate per DMA (generated, labelled) so "unusual report volume" has a baseline.

## 7. `docs/DATA_NOTE.md` template (required deliverable)
1. **Sources & provenance** — which files, which are original vs generated. 2. **Generation method** — window, seed, seasonality, noise, calibration, what is *not* simulated.
3. **Assumptions** — pressure kPa lower = worse; night flow ≈ leak proxy; UTC+6; baseline excludes artifact/surge days; one report ≈ one household voice.
4. **Cleaning rules** — table from §2–3. 5. **Quarantine** of `ground_truth_tag`. 6. **Known false-positive classes** — billing batch, heat surge, report virality, stale feed.
7. **Limitations** — synthetic baseline (confidence capped 0.75), 2/8 polygons, 5-day real window, no hydraulics, gazetteer incomplete, small-sample CUSUM. 8. **Reproduce** — one command.
