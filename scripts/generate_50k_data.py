"""Generate a reproducible, schema-compliant 50,000-record Dhaka NRW dataset.

Outputs into data/Data_Pack/scale_50k/ (keeping Data_Pack/samples/ untouched):
  - dma_master_50k.csv        :    42 additional DMAs (+8 starter = 50 total)
  - dma_boundaries_50k.geojson:    42 GeoJSON polygons for map boundaries
  - dma_metrics_50k.csv       : 42,000 hourly/multi-day telemetry rows
  - citizen_reports_50k.csv   :  4,000 EN/BN/Banglish citizen reports
  - pressure_events_50k.csv   :  2,500 pressure anomaly events
  - work_orders_50k.csv       :  1,200 field/analyst work orders
  - critical_sites_50k.csv    :    150 hospitals, clinics, schools
  - landmark_gazetteer_50k.csv:     90 bilingual Dhaka landmark aliases
  - crews_50k.csv             :     18 shift crews across Dhaka zones
Total generated records = 42 + 42,000 + 4,000 + 2,500 + 1,200 + 150 + 90 + 18 = 50,000.

All records obey Data_Pack/schemas/*.json and safe-wording rules.
"""
from __future__ import annotations

import csv
import json
import math
from datetime import datetime, timedelta, timezone
from pathlib import Path
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
SAMPLES_DIR = ROOT / "data" / "Data_Pack" / "samples"
OUT_DIR = ROOT / "data" / "Data_Pack" / "scale_50k"

REF_NOW = datetime(2025, 12, 1, 18, 0, 0, tzinfo=timezone.utc)
REF_DAY = datetime(2025, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

# Additional 42 realistic Dhaka zones/wards (matching ^DMA-[A-Z]{3}-[0-9]{3}$)
NEW_ZONES = [
    ("DMA-BAN-001", "Banani Road 11", "BAN", 23.7937, 90.4066, 39000, 14.8),
    ("DMA-BAN-004", "Banani Chairman Bari", "BAN", 23.7885, 90.4012, 34500, 13.1),
    ("DMA-GUL-002", "Gulshan-1 Circle", "GUL", 23.7805, 90.4168, 44000, 17.5),
    ("DMA-GUL-008", "Gulshan-2 West", "GUL", 23.7950, 90.4140, 41000, 16.2),
    ("DMA-BSH-003", "Bashundhara Block C", "BSH", 23.8152, 90.4312, 52000, 21.4),
    ("DMA-BSH-009", "Bashundhara Block G", "BSH", 23.8214, 90.4405, 48500, 19.8),
    ("DMA-BAR-006", "Baridhara Diplomatic", "BAR", 23.8035, 90.4220, 26000, 10.9),
    ("DMA-BAR-010", "Baridhara J-Block", "BAR", 23.8080, 90.4275, 36000, 14.2),
    ("DMA-BDR-004", "Badda Link Road", "BDR", 23.7801, 90.4265, 58000, 23.0),
    ("DMA-BDR-015", "Middle Badda Bazaar", "BDR", 23.7745, 90.4258, 63000, 24.1),
    ("DMA-RMP-002", "Rampura TV Gate", "RMP", 23.7618, 90.4215, 54000, 20.6),
    ("DMA-RMP-013", "Banasree Block D", "RMP", 23.7634, 90.4332, 49500, 18.9),
    ("DMA-KHL-005", "Khilgaon Taltola", "KHL", 23.7518, 90.4250, 51000, 19.2),
    ("DMA-KHL-018", "Malibagh Railgate", "KHL", 23.7495, 90.4125, 47000, 17.8),
    ("DMA-MGB-006", "Moghbazar Wireless", "MGB", 23.7485, 90.4038, 45000, 16.4),
    ("DMA-MGB-011", "Eskaton Garden", "MGB", 23.7450, 90.3982, 33000, 12.1),
    ("DMA-FRM-003", "Farmgate Indira Rd", "FRM", 23.7575, 90.3885, 56000, 21.0),
    ("DMA-FRM-016", "Tejgaon Industrial", "FRM", 23.7642, 90.3992, 31000, 15.7),
    ("DMA-KWR-007", "Kawran Bazar East", "KWR", 23.7512, 90.3932, 28500, 11.4),
    ("DMA-SHB-001", "Shahbagh More", "SHB", 23.7385, 90.3958, 29000, 11.8),
    ("DMA-DHN-009", "Dhanmondi Satmasjid", "DHN", 23.7428, 90.3742, 43000, 15.9),
    ("DMA-DHN-014", "Jigatola Bus Stand", "DHN", 23.7392, 90.3718, 46500, 17.1),
    ("DMA-KLB-005", "Kalabagan Lake Circus", "KLB", 23.7478, 90.3810, 38500, 14.4),
    ("DMA-MDP-004", "Mohammadpur Town Hall", "MDP", 23.7635, 90.3622, 57000, 22.4),
    ("DMA-MDP-012", "Adabor Ring Road", "MDP", 23.7712, 90.3585, 53500, 20.8),
    ("DMA-SYL-008", "Shyamoli Square", "SYL", 23.7750, 90.3658, 48000, 18.2),
    ("DMA-KLP-002", "Kallyanpur Main Rd", "KLP", 23.7795, 90.3602, 50500, 19.5),
    ("DMA-MRZ-006", "Mirpur-1 Zoo Road", "MRZ", 23.7962, 90.3528, 62000, 24.8),
    ("DMA-MRZ-014", "Mirpur-2 Stadium", "MRZ", 23.8045, 90.3620, 49000, 18.7),
    ("DMA-MRZ-021", "Kazipara Metro", "MRZ", 23.7985, 90.3728, 55500, 21.6),
    ("DMA-SHW-003", "Shewrapara West", "SHW", 23.7912, 90.3745, 51500, 19.9),
    ("DMA-KFR-009", "Kafrul Taltola", "KFR", 23.7880, 90.3820, 46000, 17.3),
    ("DMA-UTT-004", "Uttara Sector 3", "UTT", 23.8645, 90.3970, 37500, 14.9),
    ("DMA-UTT-016", "Uttara Sector 11", "UTT", 23.8762, 90.3878, 44500, 17.6),
    ("DMA-UTT-022", "Uttara Diabari", "UTT", 23.8790, 90.3645, 35000, 16.0),
    ("DMA-DKN-005", "Dakshinkhan Bazar", "DKN", 23.8548, 90.4215, 59500, 23.7),
    ("DMA-KHL-025", "Khilkhet Nikunja 2", "KHL", 23.8295, 90.4188, 41500, 15.8),
    ("DMA-JTR-010", "Jatrabari Shanir Akhra", "JTR", 23.7025, 90.4530, 64000, 25.2),
    ("DMA-JTR-018", "Demra Staff Quarter", "JTR", 23.7195, 90.4840, 47500, 20.1),
    ("DMA-SYD-007", "Sayedabad Terminal", "SYD", 23.7178, 90.4270, 52500, 19.4),
    ("DMA-LBG-004", "Lalbagh Fort Area", "LBG", 23.7192, 90.3882, 61000, 22.8),
    ("DMA-CHW-008", "Chawkbazar Urdu Rd", "CHW", 23.7155, 90.3958, 57500, 21.1),
]


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def read_starter_dmas() -> list[dict]:
    with (SAMPLES_DIR / "dma_master.csv").open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def read_starter_anchors() -> dict[str, tuple[float, float, float]]:
    anchors: dict[str, tuple[float, float, float]] = {}
    with (SAMPLES_DIR / "dma_metrics.csv").open("r", encoding="utf-8-sig", newline="") as f:
        rows = sorted(csv.DictReader(f), key=lambda r: r["ts"])
    for r in rows:
        did = r["dma_id"]
        if did not in anchors:
            anchors[did] = (
                float(r["inflow_kl"]),
                float(r["metered_consumption_kl"]),
                float(r["night_flow_kl_h"]),
            )
    return anchors


def main() -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(2026)

    starter_dmas = read_starter_dmas()
    starter_ids = {d["dma_id"] for d in starter_dmas}
    starter_anchors = read_starter_anchors()

    # 1. dma_master_50k.csv (42 new DMAs -> 50 total)
    new_dma_rows = []
    for dma_id, name, zone, lat, lon, pop, pipe_km in NEW_ZONES:
        new_dma_rows.append({
            "dma_id": dma_id,
            "name": name,
            "zone_code": zone,
            "centroid_lat": f"{lat:.4f}",
            "centroid_lon": f"{lon:.4f}",
            "population_est": str(pop),
            "pipe_km_est": f"{pipe_km:.1f}",
            "parent_dma_id": "",
        })
    with (OUT_DIR / "dma_master_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["dma_id", "name", "zone_code", "centroid_lat", "centroid_lon", "population_est", "pipe_km_est", "parent_dma_id"])
        w.writeheader()
        w.writerows(new_dma_rows)

    all_dmas = starter_dmas + new_dma_rows
    assert len(new_dma_rows) == 42 and len(all_dmas) == 50

    # 2. dma_boundaries_50k.geojson (42 hexagonal DMA boundary polygons)
    features = []
    for row in new_dma_rows:
        lat = float(row["centroid_lat"])
        lon = float(row["centroid_lon"])
        r_lat = 0.0042 + float(rng.uniform(-0.0006, 0.0008))
        r_lon = 0.0048 + float(rng.uniform(-0.0006, 0.0008))
        ring = []
        for k in range(6):
            ang = math.radians(k * 60 + 15)
            ring.append([round(lon + r_lon * math.cos(ang), 5), round(lat + r_lat * math.sin(ang), 5)])
        ring.append(ring[0])
        features.append({
            "type": "Feature",
            "properties": {"dma_id": row["dma_id"], "name": row["name"], "zone_code": row["zone_code"]},
            "geometry": {"type": "Polygon", "coordinates": [ring]},
        })
    (OUT_DIR / "dma_boundaries_50k.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, indent=2), encoding="utf-8"
    )

    # 3. dma_metrics_50k.csv (42,000 rows = 50 DMAs x 840 timestamps = 35 days hourly)
    # Starter DMAs keep dates strictly < 2025-10-31T00:00:00Z so starter 28d baseline + Dec 1 rows stay untouched.
    # New 42 DMAs run hourly up to 2025-12-01T00:00:00Z with varied leak/surge/artifact profiles.
    leak_dmas = {"DMA-BDR-015", "DMA-FRM-003", "DMA-MRZ-006", "DMA-JTR-010", "DMA-BAN-001", "DMA-MDP-004"}
    surge_leak_dmas = {"DMA-RMP-013", "DMA-SYD-007", "DMA-LBG-004"}
    billing_dmas = {"DMA-BAR-006", "DMA-KWR-007", "DMA-UTT-004"}
    stale_flag_dmas = {"DMA-DKN-005", "DMA-SHW-003"}

    metric_rows = []
    for dma in all_dmas:
        dma_id = dma["dma_id"]
        if dma_id in starter_anchors:
            base_inf, base_met, base_nf = starter_anchors[dma_id]
        else:
            pop = int(float(dma["population_est"]))
            base_inf = max(180.0, round(pop * 0.0125 + float(rng.uniform(-15, 25)), 1))
            base_met = round(base_inf * float(rng.uniform(0.91, 0.96)), 1)
            base_nf = round(base_inf * 0.026, 2)

        end_dt = datetime(2025, 10, 30, 23, 0, 0, tzinfo=timezone.utc) if dma_id in starter_ids else REF_DAY
        start_dt = end_dt - timedelta(hours=839)
        for h in range(840):
            dt = start_dt + timedelta(hours=h)
            diurnal = 1.0 + 0.08 * math.sin(2.0 * math.pi * (dt.hour / 24.0))
            inf = max(50.0, base_inf * diurnal * float(rng.normal(1.0, 0.018)))
            met = max(40.0, base_met * diurnal * float(rng.normal(1.0, 0.018)))
            nf = max(3.0, base_nf * float(rng.normal(1.0, 0.022)))
            flags = "ok"
            gt = ""

            # Inject realistic final-48h operational signals on selected new DMAs
            if dma_id not in starter_ids and h >= 792:
                prog = (h - 792) / 48.0
                if dma_id in leak_dmas:
                    nf *= 1.24 + 0.14 * prog
                    inf *= 1.07 + 0.05 * prog
                    gt = "physical_leak_onset"
                elif dma_id in surge_leak_dmas:
                    inf *= 1.25 + 0.06 * prog
                    met *= 1.15
                    nf *= 1.18 + 0.08 * prog
                    gt = "heat_demand_surge"
                elif dma_id in billing_dmas and h >= 830:
                    met = round(inf * 1.28, 2)
                    flags = "billing_batch"
                    gt = "billing_batch_artifact"
                elif dma_id in stale_flag_dmas and h == 816:
                    flags = "estimated"

            nf = min(nf, inf / 24.0 * 0.88)
            metric_rows.append({
                "dma_id": dma_id,
                "ts": iso_z(dt),
                "metered_consumption_kl": f"{met:.2f}",
                "night_flow_kl_h": f"{nf:.2f}",
                "inflow_kl": f"{inf:.2f}",
                "data_quality_flags": flags,
                "ground_truth_tag": gt,
            })

    with (OUT_DIR / "dma_metrics_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["dma_id", "ts", "metered_consumption_kl", "night_flow_kl_h", "inflow_kl", "data_quality_flags", "ground_truth_tag"])
        w.writeheader()
        w.writerows(metric_rows)

    # 4. landmark_gazetteer_50k.csv (90 bilingual landmarks across new DMAs)
    gaz_rows = []
    for idx in range(90):
        dma = new_dma_rows[idx % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        lat = float(dma["centroid_lat"]) + float(rng.uniform(-0.0025, 0.0025))
        lon = float(dma["centroid_lon"]) + float(rng.uniform(-0.0025, 0.0025))
        base_name = dma["name"]
        suffix = ["More", "Bazaar", "Mosque", "Gate", "School", "Bridge"][idx % 6]
        lm_name = f"{base_name} {suffix}"
        aliases = f"{lm_name.lower()}|{base_name.lower()} {suffix.lower()}|{dma['zone_code'].lower()} {suffix.lower()}"
        gaz_rows.append({
            "landmark_id": f"LMK-{101 + idx:03d}",
            "landmark": lm_name,
            "aliases": aliases,
            "dma_id": dma_id,
            "lat": f"{lat:.5f}",
            "lon": f"{lon:.5f}",
        })
    with (OUT_DIR / "landmark_gazetteer_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["landmark_id", "landmark", "aliases", "dma_id", "lat", "lon"])
        w.writeheader()
        w.writerows(gaz_rows)

    # 5. citizen_reports_50k.csv (4,000 EN/BN/Banglish citizen reports)
    channels = ["app", "call_center", "social", "ward_booth"]
    templates = [
        ("en", "Low pressure along main supply line near {lm}; suspected service interruption"),
        ("en", "Weak tap flow since early morning around {lm}; needs inspection"),
        ("bn", "{lm} এলাকায় সকাল থেকে পানির চাপ খুব কম; পরীক্ষা করা প্রয়োজন"),
        ("bn", "{lm} সংলগ্ন সড়কে পানির প্রবাহ কমে গেছে"),
        ("mixed", "{lm} er pashe line e pani astece na properly since morning"),
        ("mixed", "{lm} area te tap pressure kom, street valve check dorkar"),
    ]
    report_rows = []
    # Keep starter DMAs undisturbed on recent hours (put starter-DMA scale reports >=3d earlier)
    for i in range(4000):
        is_starter_target = (i % 10 == 0)
        dma = starter_dmas[i % len(starter_dmas)] if is_starter_target else new_dma_rows[i % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        lm_candidates = [g for g in gaz_rows if g["dma_id"] == dma_id]
        lm = lm_candidates[0]["landmark"] if lm_candidates else dma["name"]
        lang, tmpl = templates[i % len(templates)]
        # Intentionally inject occasional Banglish marked as 'en' (realistic Data_Pack quirk)
        stored_lang = "en" if (lang == "mixed" and i % 4 == 0) else lang
        offset_mins = int(rng.integers(4320, 43200)) if is_starter_target else int(rng.integers(15, 28800))
        ts = REF_NOW - timedelta(minutes=offset_mins)
        dup_of = ""
        if i > 10 and (i % 7 == 0):
            dup_of = f"RPT-{20000 + i - 1}"
        hint = "" if (i % 18 == 0 and not is_starter_target) else dma_id
        has_coords = (i % 12 != 0)
        lat = f"{float(dma['centroid_lat']) + float(rng.uniform(-0.003, 0.003)):.5f}" if has_coords else ""
        lon = f"{float(dma['centroid_lon']) + float(rng.uniform(-0.003, 0.003)):.5f}" if has_coords else ""
        report_rows.append({
            "report_id": f"RPT-{20000 + i}",
            "ts": iso_z(ts),
            "channel": channels[i % len(channels)],
            "text": tmpl.format(lm=lm),
            "language": stored_lang,
            "landmark": lm if (hint or i % 3 != 0) else "",
            "dma_id_hint": hint,
            "lat": lat,
            "lon": lon,
            "duplicate_of": dup_of,
        })
    with (OUT_DIR / "citizen_reports_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["report_id", "ts", "channel", "text", "language", "landmark", "dma_id_hint", "lat", "lon", "duplicate_of"])
        w.writeheader()
        w.writerows(report_rows)

    # 6. pressure_events_50k.csv (2,500 pressure events)
    pe_rows = []
    sevs = ["low", "medium", "high"]
    for i in range(2500):
        dma = new_dma_rows[i % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        zone = dma["zone_code"]
        num = dma_id.split("-")[-1]
        ts_start = REF_NOW - timedelta(minutes=int(rng.integers(40, 40000)))
        sev = "high" if (dma_id in leak_dmas and i % 3 == 0) else sevs[i % len(sevs)]
        pkpa = round(float(rng.uniform(75.0, 128.0) if sev == "high" else rng.uniform(130.0, 210.0)), 1)
        pe_rows.append({
            "event_id": f"PE-{5000 + i}",
            "dma_id": dma_id,
            "ts_start": iso_z(ts_start),
            "ts_end": iso_z(ts_start + timedelta(minutes=45)) if (i % 4 != 0) else "",
            "severity": sev,
            "pressure_kpa": f"{pkpa:.1f}",
            "sensor_id": f"SNS-{zone}-{num}A",
            "feed_status": "live",
        })
    with (OUT_DIR / "pressure_events_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["event_id", "dma_id", "ts_start", "ts_end", "severity", "pressure_kpa", "sensor_id", "feed_status"])
        w.writeheader()
        w.writerows(pe_rows)

    # 7. work_orders_50k.csv (1,200 work orders; safe wording only)
    wo_types = ["suspected_leak", "meter_audit", "pressure_survey", "illegal_connection_review"]
    wo_statuses = ["open", "assigned", "in_progress", "closed", "escalated"]
    wo_resolutions = ["leak_repaired", "false_positive", "billing_artifact", "no_fault_found", "duplicate", "other"]
    wo_rows = []
    for i in range(1200):
        dma = new_dma_rows[i % len(new_dma_rows)]
        opened = REF_NOW - timedelta(hours=int(rng.integers(6, 720)))
        st = wo_statuses[i % len(wo_statuses)]
        closed_at = iso_z(opened + timedelta(hours=18)) if st == "closed" else ""
        res_code = wo_resolutions[i % len(wo_resolutions)] if st == "closed" else ""
        assignee = "null" if st == "open" else ("crew_lead_night" if i % 2 == 0 else "nrw_analyst")
        wo_rows.append({
            "wo_id": f"WO-{10000 + i}",
            "dma_id": dma["dma_id"],
            "opened_at": iso_z(opened),
            "type": wo_types[i % len(wo_types)],
            "status": st,
            "priority_hint": "high" if dma["dma_id"] in leak_dmas else sevs[i % 3],
            "sla_hours_remaining": f"{float(rng.uniform(4.0, 96.0)):.1f}",
            "assignee_role": assignee,
            "closed_at": closed_at,
            "resolution_code": res_code,
            "notes": f"Routine verification ticket in {dma['name']}; suspected loss check",
        })
    with (OUT_DIR / "work_orders_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["wo_id", "dma_id", "opened_at", "type", "status", "priority_hint", "sla_hours_remaining", "assignee_role", "closed_at", "resolution_code", "notes"])
        w.writeheader()
        w.writerows(wo_rows)

    # 8. critical_sites_50k.csv (150 clinics, schools, hospitals)
    site_types = ["clinic", "hospital", "school"]
    site_rows = []
    for i in range(150):
        dma = new_dma_rows[i % len(new_dma_rows)]
        st = site_types[i % len(site_types)]
        lat = float(dma["centroid_lat"]) + float(rng.uniform(-0.0028, 0.0028))
        lon = float(dma["centroid_lon"]) + float(rng.uniform(-0.0028, 0.0028))
        site_rows.append({
            "site_id": f"SITE-{200 + i}",
            "name": f"{dma['name']} {st.title()} #{(i // len(new_dma_rows)) + 1}",
            "site_type": st,
            "dma_id": dma["dma_id"],
            "lat": f"{lat:.5f}",
            "lon": f"{lon:.5f}",
        })
    with (OUT_DIR / "critical_sites_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["site_id", "name", "site_type", "dma_id", "lat", "lon"])
        w.writeheader()
        w.writerows(site_rows)

    # 9. crews_50k.csv (18 crews across zones)
    crew_types = ["acoustic_survey", "excavation_repair", "pressure_survey", "meter_audit"]
    zones_list = sorted({d["zone_code"] for d in new_dma_rows})
    crew_rows = []
    for i in range(18):
        shift = "night" if i % 2 == 0 else "day"
        status = "available" if i < 6 else ("busy" if i < 12 else "off_shift")
        s_start = "2025-12-01T16:00:00Z" if shift == "night" else "2025-12-01T02:00:00Z"
        s_end = "2025-12-02T02:00:00Z" if shift == "night" else "2025-12-01T14:00:00Z"
        crew_rows.append({
            "crew_id": f"CRW-{100 + i}",
            "crew_name": f"Dhaka {crew_types[i % 4].replace('_', ' ').title()} Unit {i + 1}",
            "crew_type": crew_types[i % 4],
            "assignee_role": "crew_lead_night" if shift == "night" else "crew_lead_day",
            "shift": shift,
            "shift_start": s_start,
            "shift_end": s_end,
            "status": status,
            "base_zone_code": zones_list[i % len(zones_list)],
            "max_jobs_per_shift": str(1 + (i % 3)),
        })
    with (OUT_DIR / "crews_50k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["crew_id", "crew_name", "crew_type", "assignee_role", "shift", "shift_start", "shift_end", "status", "base_zone_code", "max_jobs_per_shift"])
        w.writeheader()
        w.writerows(crew_rows)

    total = len(new_dma_rows) + len(metric_rows) + len(report_rows) + len(pe_rows) + len(wo_rows) + len(site_rows) + len(gaz_rows) + len(crew_rows)
    manifest = {
        "generated_at": iso_z(REF_NOW),
        "total_records": total,
        "counts": {
            "dma_master": len(new_dma_rows),
            "dma_metrics": len(metric_rows),
            "citizen_reports": len(report_rows),
            "pressure_events": len(pe_rows),
            "work_orders": len(wo_rows),
            "critical_sites": len(site_rows),
            "landmark_gazetteer": len(gaz_rows),
            "crews": len(crew_rows),
            "boundary_polygons": len(features),
        },
    }
    (OUT_DIR / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"Generated scale_50k pack: {total} records -> {OUT_DIR}")


if __name__ == "__main__":
    main()
