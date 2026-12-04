# AquaWatch Architecture Diagram & Synthetic Datasets

**Live App:** [https://aquawatch.luzayer.xyz](https://aquawatch.luzayer.xyz)  
**Interactive Architecture Pages:** `/infra` (public) · `/#infra` (`07 Infra` operator view)

---

## 1. System Architecture Diagram

![AquaWatch System Architecture Diagram](architecture_diagram.png)

### Pipeline Stages
1. **Schema Ingest (`backend/ingestion.py`):**
   - Loads baseline `Data_Pack/samples/` + active extended scale pack (`scale_200k` by default, or `scale_50k`, or `starter`).
   - Validates all rows against `Data_Pack/schemas/*.json`; invalid rows are rejected, PII-redacted (`PII_PATTERN`), and logged to `rejected_ingest_log`.
   - Strips `ground_truth_tag` on ingest so labels never enter production ranking (used offline by `backend/validation.py` only).
   - Builds per-DMA hash indexes (`metrics_by_dma`, `events_by_dma`, `work_orders_by_dma`, `sites_by_dma`).
2. **Four Independent CPU Intelligence Roles (`backend/intelligence.py`):**
   - **Temporal / NRW (`0.40`):** Per-DMA median baseline (`np.median`, excluding `billing_batch`) + 5-step one-sided **CUSUM** detector + apparent loss (`inflow_kl - metered_consumption_kl`).
   - **Hydraulic Stress (`0.25`):** Severity-weighted pressure events + open work-order age & SLA urgency + replay-clock freshness.
   - **Citizen Report NLP (`0.20`):** Multilingual EN / Bangla / Banglish handling + `landmark_gazetteer` alias mapping + `scikit-learn TfidfVectorizer(ngram_range=(1,2), min_df=1)` + pairwise `cosine_similarity >= 0.65` + `duplicate_of` collapsing + anti-viral `0.85` score cap.
   - **Impact & Constraints (`0.15`):** Multi-criteria score over critical sites (`clinic`, `hospital`, `school`), SLA-urgent WOs (`<24h`), and available shift crews.
3. **Policy Fusion & Guardrails (`fusion-policy-v2.1.0`):**
   - Weighted score `0.40·R1 + 0.25·R2 + 0.20·R3 + 0.15·R4` with F1–F4 guardrails (billing artifact suppression, verification-first conflict mode, per-DMA degraded confidence caps on stale/offline feeds, and deterministic fallback ranker).
4. **Storage, Operator UI & Observability:**
   - SQLite `aquapulse_cases.db` (`4,608` synced cases + append-only `case_audit`), SQLite `aquapulse_auth.db` (bcrypt + JWT 5-role RBAC), FastAPI + GZip + serialized queue cache, React 18 SPA + Google Maps (`94` GeoJSON polygons) + Prometheus `/metrics`, `/healthz`, `/readyz`.

---

## 2. All Synthetic Datasets in This Project

All telemetry, IDs, coordinates, polygons, reports, work orders, pressure events, critical sites, landmarks, and crews in this repository are **100% synthetic**.

### Summary Inventory
| Dataset Layer | Location / Generator | Records Generated | Loaded Totals (Combined with Starter) |
|---|---|---:|---|
| **Starter Pack** | `data/Data_Pack/samples/` | 55 rows + 2 polygons | `8` DMAs, `17` observed metrics, `5` reports, `4` WOs, `3` pressure events, `5` sites, `8` landmarks, `5` crews |
| **28-Day Baseline Extension** | `backend/ingestion.py` (`_extend_baseline_28d`) | `224` rows (`8 × 28`) | `241` total metrics (`17` observed + `224` synthetic 28d) in `starter` mode |
| **50K Scale Pack** | `data/Data_Pack/scale_50k/` ([generate_50k_data.py](../scripts/generate_50k_data.py)) | `50,000` records (+`42` polys) | `50,279` total records (`50` DMAs, `42,241` metrics, `4,005` reports, `2,503` pressure events, `1,204` WOs) |
| **200K (2 Lacs) Scale Pack (Default)** | `data/Data_Pack/scale_200k/` ([generate_200k_data.py](../scripts/generate_200k_data.py)) | `200,000` records (+`92` polys) | `200,279` total records (`100` DMAs, `170,241` metrics, `16,005` reports, `8,503` pressure events, `4,504` WOs, `505` sites, `368` landmarks, `53` crews) |

---

### 2.1. 28-Day Synthetic Baseline Extension (`backend/ingestion.py`)
- **Generator:** `DataStore._extend_baseline_28d` with deterministic seed `numpy.random.default_rng(42)`.
- **Coverage:** 28 days (`d = 1..28`) immediately preceding each starter DMA's earliest real timestamp (`224` rows total).
- **Generation Formula:**
  - `inflow = max(10.0, base_inflow * N(1.0, 0.025))`
  - `metered = max(5.0, base_metered * N(1.0, 0.025))`
  - `night_flow = min(inflow / 24.0 * 0.9, max(1.0, base_nf * N(1.0, 0.03)))`
- **Tags:** `data_quality_flags = ["ok", "synthetic_baseline"]`, `is_synthetic = True`, `source = "synthetic_28d_generator"`.

---

### 2.2. 200,000-Record (`scale_200k`) Synthetic Dataset Breakdown

Manifest ([data/Data_Pack/scale_200k/manifest.json](../data/Data_Pack/scale_200k/manifest.json)):
- `dma_master_200k.csv`: **92** additional Dhaka DMAs (`100` DMAs total)
- `dma_boundaries_200k.geojson`: **92** hexagonal GeoJSON polygons (`94` polygons total)
- `dma_metrics_200k.csv`: **170,000** hourly telemetry rows (`1,700` hours × `100` DMAs)
- `citizen_reports_200k.csv`: **16,000** multilingual EN / BN / Banglish citizen reports
- `pressure_events_200k.csv`: **8,500** sensor pressure events
- `work_orders_200k.csv`: **4,500** field/analyst work orders
- `critical_sites_200k.csv`: **500** clinics, hospitals, and schools
- `landmark_gazetteer_200k.csv`: **360** bilingual Dhaka landmark aliases
- `crews_200k.csv`: **48** day/night crews across Dhaka zones
- **Total Generated:** `92 + 170,000 + 16,000 + 8,500 + 4,500 + 500 + 360 + 48 = 200,000` records.

#### Sample Rows from `data/Data_Pack/scale_200k/`

**1) `dma_master_200k.csv` (92 rows):**
```csv
dma_id,name,zone_code,centroid_lat,centroid_lon,population_est,pipe_km_est,parent_dma_id
DMA-BAN-100,Banani Block A,BAN,23.7989,90.4131,29107,26.2,
DMA-GUL-101,Gulshan Block A,GUL,23.7901,90.4248,29321,11.7,
DMA-BSH-102,Bashundhara Block A,BSH,23.8233,90.4419,63668,19.9,
DMA-BAR-103,Baridhara Block A,BAR,23.8120,90.4291,58598,28.5,
DMA-BDR-104,Badda Block A,BDR,23.7737,90.4165,60073,12.8,
```

**2) `dma_metrics_200k.csv` (170,000 rows):**
```csv
dma_id,ts,metered_consumption_kl,night_flow_kl_h,inflow_kl,data_quality_flags,ground_truth_tag
DMA-GUL-014,2025-08-21T04:00:00Z,732.29,18.34,789.61,ok,
DMA-GUL-014,2025-08-21T05:00:00Z,738.65,18.42,780.75,ok,
DMA-GUL-014,2025-08-21T06:00:00Z,745.64,17.70,790.61,ok,
DMA-GUL-014,2025-08-21T07:00:00Z,755.80,18.54,767.85,ok,
DMA-GUL-014,2025-08-21T08:00:00Z,765.56,19.58,794.93,ok,
```

**3) `citizen_reports_200k.csv` (16,000 rows):**
```csv
report_id,ts,channel,text,language,landmark,dma_id_hint,lat,lon,duplicate_of
RPT-30000,2025-10-24T21:30:00Z,app,Low pressure along main supply line near Mohammadpur Beribadh; suspected service interruption,en,Mohammadpur Beribadh,DMA-GUL-014,,,
RPT-30001,2025-11-15T20:08:00Z,call_center,Weak tap flow since early morning around Gulshan Block A Gate #2; needs inspection,en,Gulshan Block A Gate #2,DMA-GUL-101,23.79289,90.42206,
RPT-30002,2025-11-18T21:02:00Z,social,Bashundhara Block A More #3 এলাকায় সকাল থেকে পানির চাপ খুব কম; পরীক্ষা করা প্রয়োজন,bn,Bashundhara Block A More #3,DMA-BSH-102,23.82480,90.43956,
RPT-30003,2025-11-06T17:15:00Z,ward_booth,Baridhara Block A Gate #4 সংলগ্ন সড়কে পানির প্রবাহ কমে গেছে,bn,Baridhara Block A Gate #4,DMA-BAR-103,23.81180,90.42893,
RPT-30004,2025-12-01T01:47:00Z,app,Badda Block A School #1 er pashe line e pani astece na properly since morning,en,Badda Block A School #1,DMA-BDR-104,23.77349,90.41772,
```

**4) `pressure_events_200k.csv` (8,500 rows):**
```csv
event_id,dma_id,ts_start,ts_end,severity,pressure_kpa,sensor_id,feed_status
PE-20000,DMA-BAN-100,2025-11-27T04:59:00Z,,high,84.2,SNS-BAN-100A,live
PE-20001,DMA-GUL-101,2025-11-26T03:10:00Z,2025-11-26T03:55:00Z,medium,158.9,SNS-GUL-101A,live
PE-20002,DMA-BSH-102,2025-11-16T00:04:00Z,2025-11-16T00:49:00Z,high,116.3,SNS-BSH-102A,live
PE-20003,DMA-BAR-103,2025-11-21T20:29:00Z,2025-11-21T21:14:00Z,low,185.9,SNS-BAR-103A,live
PE-20004,DMA-BDR-104,2025-11-24T15:08:00Z,,medium,183.0,SNS-BDR-104A,live
```

**5) `work_orders_200k.csv` (4,500 rows):**
```csv
wo_id,dma_id,opened_at,type,status,priority_hint,sla_hours_remaining,assignee_role,closed_at,resolution_code,notes
WO-30000,DMA-BAN-100,2025-11-06T18:00:00Z,suspected_leak,open,high,64.2,null,,,Routine verification ticket in Banani Block A; suspected loss check
WO-30001,DMA-GUL-101,2025-11-05T09:00:00Z,meter_audit,assigned,medium,33.4,nrw_analyst,,,Routine verification ticket in Gulshan Block A; suspected loss check
WO-30002,DMA-BSH-102,2025-11-08T20:00:00Z,pressure_survey,in_progress,high,52.7,crew_lead_night,,,Routine verification ticket in Bashundhara Block A; suspected loss check
WO-30003,DMA-BAR-103,2025-10-21T19:00:00Z,illegal_connection_review,closed,low,64.1,nrw_analyst,2025-10-22T13:00:00Z,no_fault_found,Routine verification ticket in Baridhara Block A; suspected loss check
WO-30004,DMA-BDR-104,2025-11-11T22:00:00Z,suspected_leak,escalated,medium,47.9,crew_lead_night,,,Routine verification ticket in Badda Block A; suspected loss check
```

**6) `critical_sites_200k.csv` (500 rows):**
```csv
site_id,name,site_type,dma_id,lat,lon
SITE-1000,Banani Block A Clinic #1,clinic,DMA-BAN-100,23.79648,90.41120
SITE-1001,Gulshan Block A Hospital #1,hospital,DMA-GUL-101,23.79199,90.42319
SITE-1002,Bashundhara Block A School #1,school,DMA-BSH-102,23.82330,90.44144
SITE-1003,Baridhara Block A Clinic #1,clinic,DMA-BAR-103,23.81371,90.42774
```

**7) `landmark_gazetteer_200k.csv` (360 rows):**
```csv
landmark_id,landmark,aliases,dma_id,lat,lon
LMK-1000,Banani Block A More #1,banani block a more #1|banani block a more,DMA-BAN-100,23.79616,90.41501
LMK-1001,Gulshan Block A Bazaar #1,gulshan block a bazaar #1|gulshan block a bazaar,DMA-GUL-101,23.79017,90.42611
LMK-1002,Bashundhara Block A Mosque #1,bashundhara block a mosque #1|bashundhara block a mosque,DMA-BSH-102,23.82109,90.44246
LMK-1003,Baridhara Block A Gate #1,baridhara block a gate #1|baridhara block a gate,DMA-BAR-103,23.81065,90.42993
```

**8) `crews_200k.csv` (48 rows):**
```csv
crew_id,crew_name,crew_type,assignee_role,shift,shift_start,shift_end,status,base_zone_code,max_jobs_per_shift
CRW-200,Dhaka Acoustic Survey Unit 1,acoustic_survey,crew_lead_night,night,2025-12-01T16:00:00Z,2025-12-02T02:00:00Z,available,BAN,1
CRW-201,Dhaka Excavation Repair Unit 2,excavation_repair,crew_lead_day,day,2025-12-01T02:00:00Z,2025-12-01T14:00:00Z,available,BAR,2
CRW-202,Dhaka Pressure Survey Unit 3,pressure_survey,crew_lead_night,night,2025-12-01T16:00:00Z,2025-12-02T02:00:00Z,available,BDR,3
CRW-203,Dhaka Meter Audit Unit 4,meter_audit,crew_lead_day,day,2025-12-01T02:00:00Z,2025-12-01T14:00:00Z,available,BNS,1
CRW-204,Dhaka Acoustic Survey Unit 5,acoustic_survey,crew_lead_night,night,2025-12-01T16:00:00Z,2025-12-02T02:00:00Z,available,BRD,2
```

**9) `dma_boundaries_200k.geojson` (92 polygon features):**
```json
{"type": "FeatureCollection", "features": [{"type": "Feature", "properties": {"dma_id": "DMA-BAN-100", "name": "Banani Block A", "zone_code": "BAN"}, "geometry": {"type": "Polygon", "coordinates": [[[90.41703, 23.79996], [90.41415, 23.80285], [90.41023, 23.80179], [90.40917, 23.79784], [90.41205, 23.79495], [90.41597, 23.79601], [90.41703, 23.79996]]]}}]}
```

---

### 2.3. 50,000-Record (`scale_50k`) Synthetic Dataset Breakdown
Manifest ([data/Data_Pack/scale_50k/manifest.json](../data/Data_Pack/scale_50k/manifest.json)):
- `dma_master_50k.csv`: **42** DMAs (`50` total with starter)
- `dma_boundaries_50k.geojson`: **42** polygons (`44` total with starter)
- `dma_metrics_50k.csv`: **42,000** hourly telemetry rows (`840` hours × `50` DMAs)
- `citizen_reports_50k.csv`: **4,000** EN / BN / Banglish reports
- `pressure_events_50k.csv`: **2,500** pressure events
- `work_orders_50k.csv`: **1,200** work orders
- `critical_sites_50k.csv`: **150** critical sites
- `landmark_gazetteer_50k.csv`: **90** landmark aliases
- `crews_50k.csv`: **18** crews
- **Total Generated:** `50,000` records.

---

### 2.4. Scenario Replay Bundles (`data/Data_Pack/scenarios/`)
- **A (`scenario_a_billing_spike/dma_metrics_overlay.csv`):** `billing_batch` consumption spike on `DMA-JTR-002` (negative apparent loss → billing artifact, not physical leak).
- **B (`scenario_b_report_flood/citizen_reports_burst.csv` + `dma_metrics_overlay.csv`):** Duplicate/viral citizen report burst on `DMA-DHN-003` with flat night-flow → verification-first, `confidence <= 0.48`.
- **C (`scenario_c_stale_pressure/pressure_feed_status.json`):** Per-DMA degraded mode (`DMA-GUL-014` stale, `DMA-MDP-007` offline, `DMA-DHN-003` live), preserving original observation values and timestamps.
- **D (`scenario_d_combined_stress/dma_metrics_overlay.csv`):** Heat demand surge + leak (`heat_demand_plus_leak`) on `DMA-MDP-007`.
- **E (`scenario_e_case_closure/work_order_update.json` + `dma_metrics_normalize.csv`):** Work order `WO-8831` closure (owner preserved, audit logged) + normalized telemetry refresh.
