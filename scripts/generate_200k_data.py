"""Generate a reproducible, schema-compliant 200,000-record (2 lacs) Dhaka NRW dataset.

Outputs into data/Data_Pack/scale_200k/ (keeping Data_Pack/samples/ untouched):
  - dma_master_200k.csv        :     92 additional DMAs (+8 starter = 100 total)
  - dma_boundaries_200k.geojson:     92 GeoJSON polygons for map boundaries
  - dma_metrics_200k.csv       :170,000 hourly telemetry rows (1,700h x 100 DMAs)
  - citizen_reports_200k.csv   : 16,000 EN/BN/Banglish citizen reports
  - pressure_events_200k.csv   :  8,500 pressure anomaly events
  - work_orders_200k.csv       :  4,500 work orders
  - critical_sites_200k.csv    :    500 hospitals, clinics, schools
  - landmark_gazetteer_200k.csv:    360 bilingual Dhaka landmark aliases
  - crews_200k.csv             :     48 shift crews across Dhaka zones
Total generated records = 92 + 170,000 + 16,000 + 8,500 + 4,500 + 500 + 360 + 48 = 200,000.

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
OUT_DIR = ROOT / "data" / "Data_Pack" / "scale_200k"

REF_NOW = datetime(2025, 12, 1, 18, 0, 0, tzinfo=timezone.utc)
REF_DAY = datetime(2025, 12, 1, 0, 0, 0, tzinfo=timezone.utc)

# 92 additional Dhaka DMAs (matching ^DMA-[A-Z]{3}-[0-9]{3}$)
ZONE_SEEDS = [
    ("BAN", "Banani", 23.7937, 90.4066),
    ("GUL", "Gulshan", 23.7860, 90.4155),
    ("BSH", "Bashundhara", 23.8165, 90.4350),
    ("BAR", "Baridhara", 23.8055, 90.4240),
    ("BDR", "Badda", 23.7780, 90.4262),
    ("RMP", "Rampura", 23.7625, 90.4240),
    ("KHL", "Khilgaon", 23.7510, 90.4210),
    ("MGB", "Moghbazar", 23.7475, 90.4015),
    ("FRM", "Farmgate", 23.7580, 90.3910),
    ("KWR", "Kawran Bazar", 23.7515, 90.3935),
    ("SHB", "Shahbagh", 23.7385, 90.3958),
    ("DHN", "Dhanmondi", 23.7435, 90.3755),
    ("KLB", "Kalabagan", 23.7478, 90.3810),
    ("MDP", "Mohammadpur", 23.7655, 90.3610),
    ("SYL", "Shyamoli", 23.7750, 90.3658),
    ("KLP", "Kallyanpur", 23.7795, 90.3602),
    ("MRZ", "Mirpur Zoo", 23.8005, 90.3585),
    ("SHW", "Shewrapara", 23.7912, 90.3745),
    ("KFR", "Kafrul", 23.7880, 90.3820),
    ("UTT", "Uttara", 23.8720, 90.3890),
    ("DKN", "Dakshinkhan", 23.8548, 90.4215),
    ("JTR", "Jatrabari", 23.7110, 90.4520),
    ("SYD", "Sayedabad", 23.7178, 90.4270),
    ("LBG", "Lalbagh", 23.7192, 90.3882),
    ("CHW", "Chawkbazar", 23.7155, 90.3958),
    ("MOT", "Motijheel", 23.7320, 90.4185),
    ("BRD", "Bangshal", 23.7225, 90.4085),
    ("KRN", "Keraniganj North", 23.7010, 90.3825),
    ("DMR", "Demra", 23.7260, 90.4820),
    ("KHK", "Khilkhet", 23.8310, 90.4195),
    ("BNS", "Banasree", 23.7630, 90.4360),
]

SUB_WARDS = [
    "Block A", "Block B", "Block C", "Block D", "Road 11", "Main Bazar",
    "West Gate", "Circle", "Link Road", "Sector 4", "South End", "Central",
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
    rng = np.random.default_rng(202602)

    starter_dmas = read_starter_dmas()
    starter_ids = {d["dma_id"] for d in starter_dmas}
    starter_anchors = read_starter_anchors()

    # 1. dma_master_200k.csv (92 new DMAs -> 100 total)
    new_dma_rows = []
    used_ids = set(starter_ids)
    idx = 0
    while len(new_dma_rows) < 92:
        z_code, z_name, base_lat, base_lon = ZONE_SEEDS[idx % len(ZONE_SEEDS)]
        block = SUB_WARDS[(idx // len(ZONE_SEEDS)) % len(SUB_WARDS)]
        num = 100 + idx
        dma_id = f"DMA-{z_code}-{num:03d}"
        idx += 1
        if dma_id in used_ids:
            continue
        used_ids.add(dma_id)
        lat = base_lat + float(rng.uniform(-0.012, 0.012))
        lon = base_lon + float(rng.uniform(-0.012, 0.012))
        pop = int(rng.integers(24000, 72000))
        pipe_km = round(float(rng.uniform(9.5, 29.0)), 1)
        new_dma_rows.append({
            "dma_id": dma_id,
            "name": f"{z_name} {block}",
            "zone_code": z_code,
            "centroid_lat": f"{lat:.4f}",
            "centroid_lon": f"{lon:.4f}",
            "population_est": str(pop),
            "pipe_km_est": f"{pipe_km:.1f}",
            "parent_dma_id": "",
        })

    with (OUT_DIR / "dma_master_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["dma_id", "name", "zone_code", "centroid_lat", "centroid_lon", "population_est", "pipe_km_est", "parent_dma_id"])
        w.writeheader()
        w.writerows(new_dma_rows)

    all_dmas = starter_dmas + new_dma_rows
    assert len(new_dma_rows) == 92 and len(all_dmas) == 100

    # 2. dma_boundaries_200k.geojson (92 hexagonal DMA boundary polygons)
    features = []
    for row in new_dma_rows:
        lat = float(row["centroid_lat"])
        lon = float(row["centroid_lon"])
        r_lat = 0.0036 + float(rng.uniform(-0.0005, 0.0007))
        r_lon = 0.0040 + float(rng.uniform(-0.0005, 0.0007))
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
    (OUT_DIR / "dma_boundaries_200k.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8"
    )

    # 3. dma_metrics_200k.csv (170,000 rows = 100 DMAs x 1,700 hourly readings)
    leak_dmas = {d["dma_id"] for i, d in enumerate(new_dma_rows) if i % 11 == 0}
    surge_leak_dmas = {d["dma_id"] for i, d in enumerate(new_dma_rows) if i % 17 == 2}
    billing_dmas = {d["dma_id"] for i, d in enumerate(new_dma_rows) if i % 19 == 4}
    stale_flag_dmas = {d["dma_id"] for i, d in enumerate(new_dma_rows) if i % 23 == 6}

    hours_per_dma = 1700
    with (OUT_DIR / "dma_metrics_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dma_id", "ts", "metered_consumption_kl", "night_flow_kl_h", "inflow_kl", "data_quality_flags", "ground_truth_tag"])
        diurnal_lut = [1.0 + 0.08 * math.sin(2.0 * math.pi * (hr / 24.0)) for hr in range(24)]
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
            start_dt = end_dt - timedelta(hours=hours_per_dma - 1)
            noises_inf = rng.normal(1.0, 0.018, size=hours_per_dma)
            noises_met = rng.normal(1.0, 0.018, size=hours_per_dma)
            noises_nf = rng.normal(1.0, 0.022, size=hours_per_dma)
            is_new = dma_id not in starter_ids

            rows_chunk = []
            for h in range(hours_per_dma):
                dt = start_dt + timedelta(hours=h)
                diu = diurnal_lut[dt.hour]
                inf = max(50.0, base_inf * diu * float(noises_inf[h]))
                met = max(40.0, base_met * diu * float(noises_met[h]))
                nf = max(3.0, base_nf * float(noises_nf[h]))
                flags = "ok"
                gt = ""

                if is_new and h >= hours_per_dma - 48:
                    prog = (h - (hours_per_dma - 48)) / 48.0
                    if dma_id in leak_dmas:
                        nf *= 1.24 + 0.14 * prog
                        inf *= 1.07 + 0.05 * prog
                        gt = "physical_leak_onset"
                    elif dma_id in surge_leak_dmas:
                        inf *= 1.25 + 0.06 * prog
                        met *= 1.15
                        nf *= 1.18 + 0.08 * prog
                        gt = "heat_demand_surge"
                    elif dma_id in billing_dmas and h >= hours_per_dma - 10:
                        met = round(inf * 1.28, 2)
                        flags = "billing_batch"
                        gt = "billing_batch_artifact"
                    elif dma_id in stale_flag_dmas and h == hours_per_dma - 24:
                        flags = "estimated"

                nf = min(nf, inf / 24.0 * 0.88)
                rows_chunk.append([
                    dma_id,
                    iso_z(dt),
                    f"{met:.2f}",
                    f"{nf:.2f}",
                    f"{inf:.2f}",
                    flags,
                    gt,
                ])
            w.writerows(rows_chunk)

    metrics_count = len(all_dmas) * hours_per_dma

    # 4. landmark_gazetteer_200k.csv (360 bilingual landmarks across new DMAs)
    gaz_rows = []
    suffixes = ["More", "Bazaar", "Mosque", "Gate", "School", "Bridge"]
    for i in range(360):
        dma = new_dma_rows[i % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        lat = float(dma["centroid_lat"]) + float(rng.uniform(-0.0028, 0.0028))
        lon = float(dma["centroid_lon"]) + float(rng.uniform(-0.0028, 0.0028))
        base_name = dma["name"]
        suffix = suffixes[i % len(suffixes)]
        lm_name = f"{base_name} {suffix} #{(i // len(new_dma_rows)) + 1}"
        aliases = f"{lm_name.lower()}|{base_name.lower()} {suffix.lower()}"
        gaz_rows.append({
            "landmark_id": f"LMK-{1000 + i:04d}",
            "landmark": lm_name,
            "aliases": aliases,
            "dma_id": dma_id,
            "lat": f"{lat:.5f}",
            "lon": f"{lon:.5f}",
        })
    with (OUT_DIR / "landmark_gazetteer_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["landmark_id", "landmark", "aliases", "dma_id", "lat", "lon"])
        w.writeheader()
        w.writerows(gaz_rows)

    lm_by_dma: dict[str, list[str]] = {}
    for g in gaz_rows:
        lm_by_dma.setdefault(g["dma_id"], []).append(g["landmark"])

    # 5. citizen_reports_200k.csv (16,000 EN/BN/Banglish citizen reports)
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
    for i in range(16000):
        is_starter_target = (i % 15 == 0)
        dma = starter_dmas[i % len(starter_dmas)] if is_starter_target else new_dma_rows[i % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        lms = lm_by_dma.get(dma_id)
        lm = lms[i % len(lms)] if lms else dma["name"]
        lang, tmpl = templates[i % len(templates)]
        stored_lang = "en" if (lang == "mixed" and i % 4 == 0) else lang
        offset_mins = int(rng.integers(4320, 60000)) if is_starter_target else int(rng.integers(15, 45000))
        ts = REF_NOW - timedelta(minutes=offset_mins)
        dup_of = f"RPT-{30000 + i - 1}" if (i > 10 and i % 7 == 0) else ""
        # Include ~2% genuinely unhinted ambiguous reports (blank dma_id_hint & generic landmark)
        is_ambig = (i % 50 == 13 and not is_starter_target)
        hint = "" if (is_ambig or (i % 18 == 0 and not is_starter_target)) else dma_id
        txt = "Tap water low pressure in neighborhood lane" if is_ambig else tmpl.format(lm=lm)
        lm_field = "" if is_ambig else lm
        has_coords = (i % 12 != 0)
        lat = f"{float(dma['centroid_lat']) + float(rng.uniform(-0.003, 0.003)):.5f}" if has_coords else ""
        lon = f"{float(dma['centroid_lon']) + float(rng.uniform(-0.003, 0.003)):.5f}" if has_coords else ""
        report_rows.append({
            "report_id": f"RPT-{30000 + i}",
            "ts": iso_z(ts),
            "channel": channels[i % len(channels)],
            "text": txt,
            "language": stored_lang,
            "landmark": lm_field,
            "dma_id_hint": hint,
            "lat": lat,
            "lon": lon,
            "duplicate_of": dup_of,
        })
    with (OUT_DIR / "citizen_reports_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["report_id", "ts", "channel", "text", "language", "landmark", "dma_id_hint", "lat", "lon", "duplicate_of"])
        w.writeheader()
        w.writerows(report_rows)

    # 6. pressure_events_200k.csv (8,500 pressure events)
    pe_rows = []
    sevs = ["low", "medium", "high"]
    for i in range(8500):
        dma = new_dma_rows[i % len(new_dma_rows)]
        dma_id = dma["dma_id"]
        zone = dma["zone_code"]
        num = dma_id.split("-")[-1]
        ts_start = REF_NOW - timedelta(minutes=int(rng.integers(40, 60000)))
        sev = "high" if (dma_id in leak_dmas and i % 3 == 0) else sevs[i % len(sevs)]
        pkpa = round(float(rng.uniform(75.0, 128.0) if sev == "high" else rng.uniform(130.0, 210.0)), 1)
        pe_rows.append({
            "event_id": f"PE-{20000 + i}",
            "dma_id": dma_id,
            "ts_start": iso_z(ts_start),
            "ts_end": iso_z(ts_start + timedelta(minutes=45)) if (i % 4 != 0) else "",
            "severity": sev,
            "pressure_kpa": f"{pkpa:.1f}",
            "sensor_id": f"SNS-{zone}-{num}A",
            "feed_status": "live",
        })
    with (OUT_DIR / "pressure_events_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["event_id", "dma_id", "ts_start", "ts_end", "severity", "pressure_kpa", "sensor_id", "feed_status"])
        w.writeheader()
        w.writerows(pe_rows)

    # 7. work_orders_200k.csv (4,500 work orders; safe wording only)
    wo_types = ["suspected_leak", "meter_audit", "pressure_survey", "illegal_connection_review"]
    wo_statuses = ["open", "assigned", "in_progress", "closed", "escalated"]
    wo_resolutions = ["leak_repaired", "false_positive", "billing_artifact", "no_fault_found", "duplicate", "other"]
    wo_rows = []
    for i in range(4500):
        dma = new_dma_rows[i % len(new_dma_rows)]
        opened = REF_NOW - timedelta(hours=int(rng.integers(6, 1200)))
        st = wo_statuses[i % len(wo_statuses)]
        closed_at = iso_z(opened + timedelta(hours=18)) if st == "closed" else ""
        res_code = wo_resolutions[i % len(wo_resolutions)] if st == "closed" else ""
        assignee = "null" if st == "open" else ("crew_lead_night" if i % 2 == 0 else "nrw_analyst")
        wo_rows.append({
            "wo_id": f"WO-{30000 + i}",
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
    with (OUT_DIR / "work_orders_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["wo_id", "dma_id", "opened_at", "type", "status", "priority_hint", "sla_hours_remaining", "assignee_role", "closed_at", "resolution_code", "notes"])
        w.writeheader()
        w.writerows(wo_rows)

    # 8. critical_sites_200k.csv (500 clinics, hospitals, schools)
    site_types = ["clinic", "hospital", "school"]
    site_rows = []
    for i in range(500):
        dma = new_dma_rows[i % len(new_dma_rows)]
        st = site_types[i % len(site_types)]
        lat = float(dma["centroid_lat"]) + float(rng.uniform(-0.0028, 0.0028))
        lon = float(dma["centroid_lon"]) + float(rng.uniform(-0.0028, 0.0028))
        site_rows.append({
            "site_id": f"SITE-{1000 + i}",
            "name": f"{dma['name']} {st.title()} #{(i // len(new_dma_rows)) + 1}",
            "site_type": st,
            "dma_id": dma["dma_id"],
            "lat": f"{lat:.5f}",
            "lon": f"{lon:.5f}",
        })
    with (OUT_DIR / "critical_sites_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["site_id", "name", "site_type", "dma_id", "lat", "lon"])
        w.writeheader()
        w.writerows(site_rows)

    # 9. crews_200k.csv (48 crews across Dhaka zones)
    crew_types = ["acoustic_survey", "excavation_repair", "pressure_survey", "meter_audit"]
    zones_list = sorted({d["zone_code"] for d in new_dma_rows})
    crew_rows = []
    for i in range(48):
        shift = "night" if i % 2 == 0 else "day"
        status = "available" if i < 16 else ("busy" if i < 32 else "off_shift")
        s_start = "2025-12-01T16:00:00Z" if shift == "night" else "2025-12-01T02:00:00Z"
        s_end = "2025-12-02T02:00:00Z" if shift == "night" else "2025-12-01T14:00:00Z"
        crew_rows.append({
            "crew_id": f"CRW-{200 + i}",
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
    with (OUT_DIR / "crews_200k.csv").open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["crew_id", "crew_name", "crew_type", "assignee_role", "shift", "shift_start", "shift_end", "status", "base_zone_code", "max_jobs_per_shift"])
        w.writeheader()
        w.writerows(crew_rows)

    total = len(new_dma_rows) + metrics_count + len(report_rows) + len(pe_rows) + len(wo_rows) + len(site_rows) + len(gaz_rows) + len(crew_rows)
    manifest = {
        "generated_at": iso_z(REF_NOW),
        "total_records": total,
        "counts": {
            "dma_master": len(new_dma_rows),
            "dma_metrics": metrics_count,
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
    print(f"Generated scale_200k pack: {total} records -> {OUT_DIR}")


if __name__ == "__main__":
    main()
