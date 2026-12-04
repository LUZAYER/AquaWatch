# AquaWatch (AquaPulse Command) — Water Loss & Leak Prioritization Platform

**Live Deployment:** [https://aquawatch.luzayer.xyz](https://aquawatch.luzayer.xyz)  
**Track:** NSUCEC NeuraHack 2026 Final — CPU-Only Multi-Signal Decision Support Platform for City Water Utilities (Dhaka)

AquaWatch fuses telemetry, hydraulic stress, multilingual citizen report NLP, and critical-site/crew constraints to prioritize suspected non-revenue water (NRW) loss while staying honest under stale, missing, or conflicting data.

---

## Live Links & Pages
- **Live Production URL:** [https://aquawatch.luzayer.xyz](https://aquawatch.luzayer.xyz)
- **Public Overview:** `/public` | **Public Infra & AI Architecture:** `/infra` | **About / Privacy / Customize:** `/about`, `/privacy`, `/customize`
- - **Admin Credentials:** `First Registered User Will Be Admin` 
- **Operator Console Views:**
  - `00 Overview`: Admin Executive Dashboard, Highest Warning spotlight, Recent Cases & Data, Data ETA & Crew Shift Windows, Priority & Water Balance charts
  - `01 Queue`: Ranked 100-DMA investigation queue with 4 role scores, caveats, 28d Night Flow sparkline, and Bangla alerts
  - `02 Map`: Real Google Maps (`94` GeoJSON polygons, priority circles, `505` critical sites, geocoded reports, `368` landmarks) + offline Schematic SVG & 3D score views
  - `03 Cases`: All **`4,608`** human-owned cases (`100` DMA cases + `4,504` work-order cases + `4` unmapped report triage cases) with search, type/status filters, pagination, transitions (`assign → acknowledge → escalate → close`), and JSON/CSV audit export
  - `04 Reports`: Searchable & paginated citizen report stream (`16,005` EN/BN/Banglish reports) with deduplication & landmark mapping
  - `05 System`: Component health, telemetry/crew/WO inventory, dataset scale switcher (`200K` / `50K` / `Starter`), Scenarios A–E, fault injection toggles, offline validation accuracy, and RBAC user management
  - `06 Database`: Live table explorer across all 12 SQLite and Schema Store tables (`200,279` records) with search, DMA filter, pagination, and JSON/CSV export
  - `07 Infra`: End-to-end architecture diagrams, CPU ML/NLP model breakdown, guardrails, storage topology, and live offline validation accuracy

---

## Architecture, Models & NLP Pipeline

### 1. Four CPU-Friendly Intelligence Roles (`backend/intelligence.py`)
| Role | Weight | Models & Techniques | Outputs |
|---|---:|---|---|
| **01 · Temporal / NRW Anomaly** | `0.40` | Per-DMA median baseline (`np.median`, excluding `billing_batch`) + 5-step one-sided **CUSUM** change-point detector (`max(0, cusum + (nf - base_nf) - 0.03 * base_nf)`) + apparent-loss balance (`inflow_kl - metered_consumption_kl`) | `night_flow_uplift`, `heat_demand_plus_leak`, `billing_artifact` suppression, `stable_baseline`, NRW band (`kL/day`) |
| **02 · Hydraulic & Asset Stress** | `0.25` | Severity-weighted pressure events (`low=0.12`, `medium=0.20`, `high=0.28`, cap `0.50`) + open work-order SLA age decay + replay-clock freshness | Per-DMA pressure stress score, `feed_status` (`live`/`stale`/`offline`), `delay_minutes` |
| **03 · Citizen Report NLP** | `0.20` | Multilingual EN/BN/Banglish text handling + `landmark_gazetteer` alias mapping + `scikit-learn TfidfVectorizer(ngram_range=(1,2), min_df=1)` + pairwise `cosine_similarity >= 0.65` + `duplicate_of` collapsing + anti-viral cap (`0.85`) | `raw_count`, `unique_count`, `dup_ratio`, ambiguous report triage flagging |
| **04 · Impact & Constraints** | `0.15` | Multi-criteria scoring over nearby clinics/hospitals/schools, SLA-urgent open work orders (`<24h`), and shift crew availability | Critical site count, `crew_constrained` flag, available crews |

### 2. Policy Fusion & Guardrails (`fusion-policy-v2.1.0`)
- **Weighted Score:** `0.40·R1 + 0.25·R2 + 0.20·R3 + 0.15·R4`
- **F1 (Billing Artifact):** Negative apparent loss + flat inflow (`billing_batch`) suppresses priority (`<= 0.25`) and routes to NRW analyst review.
- **F2 (Report Flood Conflict):** `>=4` reports with flat SCADA night-flow sets verification-first (`confidence=0.48`, `review_required=True`).
- **F3 (Per-DMA Degraded Mode):** Stale/offline pressure telemetry caps confidence (`0.45` stale, `0.30` offline) while preserving last known readings and original observation timestamps.
- **F4 (Role/Fusion Fallback):** Disabled or failing roles fuse remaining signals (`confidence<=0.40`); disabled fusion activates `deterministic_fallback_rank()` (`confidence=0.30`, manual review).
- **Privacy & Safe Wording:** Regex `PII_PATTERN` redacts phone numbers/emails before logs and APIs; `ground_truth_tag` is stripped on ingest and quarantined strictly for offline evaluation (`backend/validation.py`).

---

## Dataset Scale (`Starter`, `50K`, and `200K / 2 Lacs`)
`data/Data_Pack/samples/` starter files remain untouched, alongside reproducible extended scale packs:
- **`scale_200k` (default live mode, `200,279` total loaded records):** `100` DMAs, `170,241` telemetry rows, `16,005` citizen reports, `8,503` pressure events, `4,504` work orders, `505` critical sites, `368` landmarks, `53` crews, `94` GeoJSON polygons. Generated via [scripts/generate_200k_data.py](scripts/generate_200k_data.py).
- **`scale_50k` (`50,279` total records):** `50` DMAs, `42,241` telemetry rows, `4,005` citizen reports, `2,503` pressure events, `1,204` work orders. Generated via [scripts/generate_50k_data.py](scripts/generate_50k_data.py).
- Switchable live at `05 System → Dataset scale mode` or `POST /api/dataset/mode/{200k|50k|starter}`.

---

## Quick Start & Deployment

### Docker Compose (Recommended)
```bash
cd aquapulse-command
cp .env.example .env   # configure AQUAPULSE_SECRET_KEY & optional GOOGLE_MAPS_API_KEY
./up.sh --build        # or: docker compose up --build -d
```
- **Local Console:** `http://127.0.0.1:8000/`
- **Public Pages:** `http://127.0.0.1:8000/public`, `/infra`, `/about`, `/privacy`, `/customize`
- **Health & Metrics:** `/health`, `/healthz`, `/readyz`, `/metrics` (Prometheus)
- **Stop:** `./down.sh`

### Local Python (No Docker)
```bash
cd aquapulse-command
python -m venv .venv && source .venv/bin/activate
pip install -r backend/requirements.txt
python -m uvicorn backend.main:app --host 0.0.0.0 --port 8000
```

---

## Verification, Accuracy & Load Test Results

### Run Test & Validation Suite
```bash
.venv/bin/python tests/test_ingest.py
.venv/bin/python tests/test_scenarios.py
.venv/bin/python tests/validate.py
.venv/bin/python tests/test_50k_scale.py
.venv/bin/python tests/test_200k_scale.py
.venv/bin/python scripts/lint_wording.py
.venv/bin/python tests/load_test.py
```

### Offline Validation Accuracy (Quarantined `ground_truth_tag`)
| Suite | Support | Binary Accuracy | Multiclass Accuracy | Precision | Recall | F1 | Billing Artifact Rejection |
|---|---:|---:|---:|---:|---:|---:|---:|
| `starter` | 9 | 100.0% | 100.00% | 100.0% | 100.0% | 100.0% | 100.0% |
| `holdout` | 2 | 100.0% | 100.00% | 100.0% | 100.0% | 100.0% | — |
| `200k` | 101 | 100.0% | 98.02% | 100.0% | 100.0% | 100.0% | 100.0% |

### Concurrent Load Test (`tests/load_test.py`, `200k` Mode, `100` DMAs)
- `200` authenticated `GET /api/queue` requests @ concurrency `20`: **`1.24s`**, **`161.0 req/s`**, **`0` errors (`0.00%`)**, **`p50: 99.7 ms`**, **`p95: 126.0 ms`**, **`p99: 130.3 ms`**.

---

## Documentation Index
- [docs/ARCHITECTURE_AND_SYNTHETIC_DATA.md](docs/ARCHITECTURE_AND_SYNTHETIC_DATA.md) (with [architecture_diagram.png](docs/architecture_diagram.png) & synthetic dataset samples)
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- [docs/DATA_NOTE.md](docs/DATA_NOTE.md)
- [docs/RESPONSIBLE_DESIGN.md](docs/RESPONSIBLE_DESIGN.md)
- [docs/VALIDATION.md](docs/VALIDATION.md)
- [docs/LOADTEST.md](docs/LOADTEST.md)
- [DEMO_CREDENTIALS.md](DEMO_CREDENTIALS.md)
