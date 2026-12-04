"""
AquaPulse Command — ingestion.

Strict, schema-aware, quirk-handling ingest matching data/Data_Pack/schemas/*.json.

Known Data_Pack quirks handled:
  * data_quality_flags: pipe-separated string in CSV -> array; unknown token -> reject.
  * literal "null"/"none"/"" -> None; work_orders assignee_role literal "null".
  * missing dma_id_hint -> landmark/text mapping via landmark_gazetteer; ambiguous -> flag.
  * billing_batch row raises metered only -> apparent loss negative (artifact, not leak).
  * invalid_ingest.csv rows rejected + logged (PII redacted); never silently dropped.
  * ground_truth_tag stripped; never fed to production ranking.
  * Scenario C overlay carries flags only; keep last known values + original timestamps.
  * 28-day synthetic baseline extension per DMA; originals untouched; is_synthetic=True.

Baseline extension is documented in docs/DATA_NOTE.md.
"""
from __future__ import annotations

import csv
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

from .models import ALLOWED_METRIC_FLAGS

logger = logging.getLogger("aquapulse.ingest")

# PII redaction for logs (phone / email / long digit runs).
PII_PATTERN = re.compile(r"(\+?\d[\d\-\s]{8,}\d|[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+)")

# Reference "now" for this evening's ops picture (matches Data_Pack timing, UTC).
REFERENCE_NOW = datetime(2025, 12, 1, 18, 0, 0, tzinfo=timezone.utc)

SYNTHETIC_FLAG = "synthetic_baseline"


def redact_pii(text: str) -> str:
    return PII_PATTERN.sub("[REDACTED]", str(text))


def clean_null(val: Any) -> Optional[str]:
    if val is None:
        return None
    if isinstance(val, float) and np.isnan(val):
        return None
    s = str(val).strip()
    return None if s.lower() in ("null", "none", "") else s


def parse_flags(raw: Any) -> List[str]:
    """CSV string -> token array. Pipe-separated. 'null'/'' -> ['ok']."""
    if raw is None or (isinstance(raw, float) and np.isnan(raw)):
        return ["ok"]
    if isinstance(raw, (list, tuple)):
        toks = [str(t).strip() for t in raw if str(t).strip()]
        return toks or ["ok"]
    s = str(raw).strip()
    if not s or s.lower() in ("null", "none"):
        return ["ok"]
    return [tok.strip() for tok in s.split("|") if tok.strip()] or ["ok"]


def parse_utc(ts_str: Any) -> datetime:
    """Strict UTC timestamp. Reject naive (no timezone) and garbage."""
    if ts_str is None:
        raise ValueError("Missing timestamp")
    if isinstance(ts_str, datetime):
        dt = ts_str
    else:
        s = str(ts_str).strip()
        if not s:
            raise ValueError("Missing timestamp")
        if s.endswith("Z"):
            s = s[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(s)
        except ValueError as e:
            raise ValueError(f"Invalid timestamp {ts_str!r}: {e}") from e
    if dt.tzinfo is None:
        raise ValueError("Timestamp must include timezone (UTC Z)")
    return dt.astimezone(timezone.utc)


def iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _to_float(val: Any) -> Optional[float]:
    """None for missing/'null'; raises ValueError for non-numeric."""
    if val is None:
        return None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        f = float(val)
        return f if np.isfinite(f) else None
    s = str(val).strip()
    if s.lower() in ("", "null", "none", "nan"):
        return None
    f = float(s)  # ValueError on 'abc'
    if not np.isfinite(f):
        raise ValueError(f"non-finite number {val!r}")
    return f


# ---------------------------------------------------------------------------
# DataStore
# ---------------------------------------------------------------------------

class DataStore:
    def __init__(self, data_pack_dir: Path):
        self.data_dir = Path(data_pack_dir)
        self.dma_master: Dict[str, Dict[str, Any]] = {}
        self.dma_metrics: List[Dict[str, Any]] = []
        self.citizen_reports: List[Dict[str, Any]] = []
        self.work_orders: Dict[str, Dict[str, Any]] = {}
        self.pressure_events: List[Dict[str, Any]] = []
        self.critical_sites: List[Dict[str, Any]] = []
        self.crews: List[Dict[str, Any]] = []
        self.gazetteer: List[Dict[str, Any]] = []
        self.boundaries: Dict[str, Any] = {"type": "FeatureCollection", "features": []}
        self.pressure_feed_status: Dict[str, Dict[str, Any]] = {}
        self.rejected_ingest_log: List[Dict[str, Any]] = []
        self.active_scenarios: List[str] = []
        self.scale_50k_enabled: bool = False
        self.scale_50k_records: int = 0
        self.dataset_scale: str = "starter"
        self.scale_records: int = 0
        self.data_version: int = 0
        self.metrics_by_dma: Dict[str, List[Dict[str, Any]]] = {}
        self.events_by_dma: Dict[str, List[Dict[str, Any]]] = {}
        self.work_orders_by_dma: Dict[str, List[Dict[str, Any]]] = {}
        self.sites_by_dma: Dict[str, List[Dict[str, Any]]] = {}
        self.reports_version: int = 0

    def _rebuild_indexes(self) -> None:
        m_idx: Dict[str, List[Dict[str, Any]]] = {d: [] for d in self.dma_master}
        for r in self.dma_metrics:
            m_idx.setdefault(r["dma_id"], []).append(r)
        for rows in m_idx.values():
            rows.sort(key=lambda x: x["ts"])
        self.metrics_by_dma = m_idx

        e_idx: Dict[str, List[Dict[str, Any]]] = {d: [] for d in self.dma_master}
        for ev in self.pressure_events:
            if ev.get("dma_id"):
                e_idx.setdefault(ev["dma_id"], []).append(ev)
        for evs in e_idx.values():
            evs.sort(key=lambda x: x.get("ts_start") or "")
        self.events_by_dma = e_idx

        w_idx: Dict[str, List[Dict[str, Any]]] = {d: [] for d in self.dma_master}
        for w in self.work_orders.values():
            if w.get("dma_id"):
                w_idx.setdefault(w["dma_id"], []).append(w)
        self.work_orders_by_dma = w_idx

        s_idx: Dict[str, List[Dict[str, Any]]] = {d: [] for d in self.dma_master}
        for s in self.critical_sites:
            if s.get("dma_id"):
                s_idx.setdefault(s["dma_id"], []).append(s)
        self.sites_by_dma = s_idx
        self.reports_version += 1
        self.data_version += 1

    def _load_scale_pack(self, scale_dir: Path, suffix: str, tag: str) -> int:
        added_dmas = self._read_csv(scale_dir / f"dma_master_{suffix}.csv")
        for row in added_dmas:
            dma_id = clean_null(row.get("dma_id"))
            if dma_id and dma_id not in self.dma_master:
                self.dma_master[dma_id] = row

        raw_metrics = self._read_csv(scale_dir / f"dma_metrics_{suffix}.csv")
        valid_metrics, _ = self.validate_and_ingest_metrics(raw_metrics, source=tag, append=False)
        self.dma_metrics.extend(valid_metrics)
        self.dma_metrics.sort(key=lambda x: (x["dma_id"], x["ts"]))

        rep_rows = [self._clean_report(r) for r in self._read_csv(scale_dir / f"citizen_reports_{suffix}.csv")]
        self.citizen_reports.extend(rep_rows)

        wo_rows = self._read_csv(scale_dir / f"work_orders_{suffix}.csv")
        for row in wo_rows:
            row["assignee_role"] = clean_null(row.get("assignee_role"))
            opened = row.get("opened_at") or row.get("created_at") or iso_z(REFERENCE_NOW)
            row["opened_at"] = opened
            row.pop("created_at", None)
            row["audit_history"] = [{
                "ts": opened,
                "action": f"imported_{tag}",
                "status": row.get("status", "open"),
                "owner": row.get("assignee_role") or "unassigned",
                "notes": f"Loaded from {tag} dataset",
            }]
            self.work_orders[row["wo_id"]] = row

        pe_rows = self._read_csv(scale_dir / f"pressure_events_{suffix}.csv")
        self.pressure_events.extend(pe_rows)

        cs_rows = self._read_csv(scale_dir / f"critical_sites_{suffix}.csv")
        self.critical_sites.extend(cs_rows)

        cr_rows = self._read_csv(scale_dir / f"crews_{suffix}.csv")
        for row in cr_rows:
            row["assignee_role"] = clean_null(row.get("assignee_role"))
            row["status"] = (clean_null(row.get("status")) or "available").lower()
            self.crews.append(row)

        gaz_rows = self._read_csv(scale_dir / f"landmark_gazetteer_{suffix}.csv")
        for row in gaz_rows:
            aliases = [a.strip().lower() for a in str(row.get("aliases", "")).split("|") if a.strip()]
            landmark = clean_null(row.get("landmark")) or clean_null(row.get("landmark_name"))
            if landmark:
                aliases.append(landmark.strip().lower())
            row["landmark"] = landmark
            row["alias_list"] = sorted(set(aliases))
            self.gazetteer.append(row)

        geo_file = scale_dir / f"dma_boundaries_{suffix}.geojson"
        if geo_file.exists():
            b_data = json.loads(geo_file.read_text(encoding="utf-8"))
            self.boundaries["features"].extend(b_data.get("features", []))

        return (
            len(added_dmas) + len(valid_metrics) + len(rep_rows) + len(wo_rows)
            + len(pe_rows) + len(cs_rows) + len(cr_rows) + len(gaz_rows)
        )

    # ------------------------------------------------------------------
    def load_baseline(self, include_50k: bool = False, scale: Optional[str] = None) -> Dict[str, int]:
        samples = self.data_dir / "samples"
        self.rejected_ingest_log.clear()
        self.active_scenarios.clear()
        self.pressure_feed_status.clear()
        req_scale = (scale or ("50k" if include_50k else "starter")).lower().strip()
        if req_scale not in ("starter", "50k", "200k"):
            req_scale = "starter"
        self.scale_50k_enabled = (req_scale == "50k")
        self.scale_50k_records = 0
        self.dataset_scale = req_scale
        self.scale_records = 0

        # 1. DMA master --------------------------------------------------
        self.dma_master = {}
        for row in self._read_csv(samples / "dma_master.csv"):
            dma_id = clean_null(row.get("dma_id"))
            if not dma_id:
                continue
            self.dma_master[dma_id] = row

        # 2. Metrics + 28-day synthetic baseline extension --------------
        raw_metrics = self._read_csv(samples / "dma_metrics.csv")
        valid_metrics, _ = self.validate_and_ingest_metrics(raw_metrics, source="baseline")
        self.dma_metrics = self._extend_baseline_28d(valid_metrics)

        # 3. Citizen reports --------------------------------------------
        self.citizen_reports = []
        for row in self._read_csv(samples / "citizen_reports.csv"):
            self.citizen_reports.append(self._clean_report(row))

        # 4. Work orders (opened_at; literal "null" assignee_role) -------
        self.work_orders = {}
        for row in self._read_csv(samples / "work_orders.csv"):
            row["assignee_role"] = clean_null(row.get("assignee_role"))
            opened = row.get("opened_at") or row.get("created_at") or iso_z(REFERENCE_NOW)
            row["opened_at"] = opened
            row.pop("created_at", None)
            row["audit_history"] = [{
                "ts": opened,
                "action": "imported_baseline",
                "status": row.get("status", "open"),
                "owner": row.get("assignee_role") or "unassigned",
                "notes": "Loaded from Data_Pack baseline",
            }]
            self.work_orders[row["wo_id"]] = row

        # 5. Pressure events, critical sites, crews, gazetteer ----------
        self.pressure_events = self._read_csv(samples / "pressure_events.csv")
        self.critical_sites = self._read_csv(samples / "critical_sites.csv")
        self.crews = []
        for row in self._read_csv(samples / "crews.csv"):
            row["assignee_role"] = clean_null(row.get("assignee_role"))
            row["status"] = (clean_null(row.get("status")) or "available").lower()
            self.crews.append(row)

        self.gazetteer = []
        for row in self._read_csv(samples / "landmark_gazetteer.csv"):
            aliases = [a.strip().lower() for a in str(row.get("aliases", "")).split("|") if a.strip()]
            landmark = clean_null(row.get("landmark")) or clean_null(row.get("landmark_name"))
            if landmark:
                aliases.append(landmark.strip().lower())
            row["landmark"] = landmark
            row["alias_list"] = sorted(set(aliases))
            self.gazetteer.append(row)

        # 6. GeoJSON boundaries (optional) ------------------------------
        geo_path = samples / "dma_boundaries.geojson"
        if geo_path.exists():
            self.boundaries = json.loads(geo_path.read_text(encoding="utf-8"))
        else:
            self.boundaries = {"type": "FeatureCollection", "features": []}

        # 6b. Optional extended scale pack (50k or 200k) -----------------
        if req_scale in ("50k", "200k"):
            scale_dir = self.data_dir / f"scale_{req_scale}"
            if scale_dir.exists():
                loaded = self._load_scale_pack(scale_dir, req_scale, f"scale_{req_scale}")
                self.scale_records = loaded
                if req_scale == "50k":
                    self.scale_50k_records = loaded
            else:
                self.dataset_scale = "starter"
                self.scale_50k_enabled = False

        self._rebuild_indexes()

        # 7. Per-DMA pressure feed status default (bound to pressure_events + dma_metrics)
        for dma_id in self.dma_master:
            dma_evs = self.events_by_dma.get(dma_id, [])
            latest_ev = dma_evs[-1] if dma_evs else None
            last_real = self._last_real_metric(dma_id)
            last_obs_ts = last_real["ts"] if last_real else self._last_metric_ts(dma_id)
            next_eta_ts, eta_mins = self._compute_next_eta(last_obs_ts)
            self.pressure_feed_status[dma_id] = {
                "dma_id": dma_id,
                "status": (latest_ev.get("feed_status") if latest_ev else None) or "live",
                "last_live_at": iso_z(REFERENCE_NOW),
                "delay_minutes": 0,
                "flags": list(last_real.get("data_quality_flags", ["ok"])) if last_real else ["ok"],
                "last_observation_ts": last_obs_ts,
                "next_expected_at": next_eta_ts,
                "eta_minutes": eta_mins,
                "overlay_ts": None,
                "sensor_id": latest_ev.get("sensor_id") if latest_ev else None,
                "pressure_kpa": _to_float(latest_ev.get("pressure_kpa")) if latest_ev else None,
                "event_severity": latest_ev.get("severity") if latest_ev else None,
                "event_ts": latest_ev.get("ts_start") if latest_ev else None,
            }

        return {
            "dmas": len(self.dma_master),
            "metrics_total_with_28d_extension": len(self.dma_metrics),
            "reports": len(self.citizen_reports),
            "work_orders": len(self.work_orders),
            "crews": len(self.crews),
            "rejected_ingest_count": len(self.rejected_ingest_log),
            "scale_50k_records": self.scale_50k_records,
            "scale_records": self.scale_records,
            "dataset_scale": self.dataset_scale,
        }

    # ------------------------------------------------------------------
    def _clean_report(self, row: Dict[str, Any]) -> Dict[str, Any]:
        row.pop("ground_truth_tag", None)  # never use in production
        row["dma_id_hint"] = clean_null(row.get("dma_id_hint"))
        row["duplicate_of"] = clean_null(row.get("duplicate_of"))
        row["landmark"] = clean_null(row.get("landmark"))
        for k in ("lat", "lon"):
            try:
                row[k] = _to_float(row.get(k))
            except ValueError:
                row[k] = None
        row["text"] = str(row.get("text", "") or "")
        return row

    # ------------------------------------------------------------------
    def validate_and_ingest_metrics(
        self, rows: List[Dict[str, Any]], source: str = "api", append: bool = False
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        accepted, rejected = [], []
        for idx, r in enumerate(rows):
            errors: List[str] = []
            dma_id = clean_null(r.get("dma_id"))
            if not dma_id:
                errors.append("Missing dma_id")
            elif dma_id not in self.dma_master:
                errors.append(f"Unknown dma_id not in dma_master: {dma_id}")

            # timestamp
            ts_dt = None
            try:
                ts_dt = parse_utc(str(r.get("ts", "")))
            except Exception as e:
                errors.append(f"Invalid ts: {e}")

            # quality flags: known tokens only (schema enum)
            flags = parse_flags(r.get("data_quality_flags"))
            for tok in flags:
                if tok not in ALLOWED_METRIC_FLAGS and tok != SYNTHETIC_FLAG:
                    errors.append(f"Unknown data_quality_flag: {tok}")

            # numeric fields; non-numeric -> reject
            inflow = metered = night_flow = None
            try:
                inflow = _to_float(r.get("inflow_kl"))
            except ValueError as e:
                errors.append(f"Invalid inflow_kl: {e}")
            try:
                metered = _to_float(r.get("metered_consumption_kl"))
            except ValueError as e:
                errors.append(f"Invalid metered_consumption_kl: {e}")
            try:
                night_flow = _to_float(r.get("night_flow_kl_h"))
            except ValueError as e:
                errors.append(f"Invalid night_flow_kl_h: {e}")

            # schema-required numeric fields
            if metered is None:
                errors.append("Missing metered_consumption_kl")
            if night_flow is None:
                errors.append("Missing night_flow_kl_h")
            # negativity (schema minimum 0)
            if inflow is not None and inflow < 0:
                errors.append("Negative inflow_kl")
            if metered is not None and metered < 0:
                errors.append("Negative metered_consumption_kl")
            if night_flow is not None and night_flow < 0:
                errors.append("Negative night_flow_kl_h")

            if errors:
                rej = {
                    "source": source,
                    "row_index": idx,
                    "dma_id": dma_id,
                    "errors": errors,
                    "raw_redacted": redact_pii(json.dumps(r, default=str)),
                    "logged_at": iso_z(datetime.now(timezone.utc)),
                }
                rejected.append(rej)
                self.rejected_ingest_log.append(rej)
                logger.warning("Rejected ingest row %s (%s): %s", idx, source, errors)
                continue

            record = {
                "dma_id": dma_id,
                "ts": iso_z(ts_dt),  # type: ignore[arg-type]
                "inflow_kl": inflow,
                "metered_consumption_kl": metered,
                "night_flow_kl_h": night_flow,
                "data_quality_flags": flags,
                "is_synthetic": False,
                "source": source,
            }
            accepted.append(record)
            if append:
                self.dma_metrics.append(record)

        if append and accepted:
            self.dma_metrics.sort(key=lambda x: (x["dma_id"], x["ts"]))
            self.data_version += 1
            for dma_id in {r["dma_id"] for r in accepted}:
                rows_d = [r for r in self.dma_metrics if r["dma_id"] == dma_id]
                rows_d.sort(key=lambda x: x["ts"])
                self.metrics_by_dma[dma_id] = rows_d
                cur = self.pressure_feed_status.get(dma_id)
                if cur is not None:
                    last_real = self._last_real_metric(dma_id)
                    last_obs_ts = last_real["ts"] if last_real else self._last_metric_ts(dma_id)
                    next_eta_ts, eta_mins = self._compute_next_eta(last_obs_ts)
                    cur["last_observation_ts"] = last_obs_ts
                    cur["next_expected_at"] = next_eta_ts
                    cur["eta_minutes"] = eta_mins
                    if last_real:
                        cur["flags"] = list(last_real.get("data_quality_flags", ["ok"]))
        return accepted, rejected

    # ------------------------------------------------------------------
    def _extend_baseline_28d(self, real_rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Add 28 synthetic days per DMA BEFORE earliest real row. Originals untouched."""
        rng = np.random.default_rng(42)
        by_dma: Dict[str, List[Dict[str, Any]]] = {}
        for r in real_rows:
            by_dma.setdefault(r["dma_id"], []).append(r)

        extended = list(real_rows)
        for dma_id, rows in by_dma.items():
            rows_sorted = sorted(rows, key=lambda x: x["ts"])
            earliest = rows_sorted[0]
            earliest_dt = parse_utc(earliest["ts"])
            base_inflow = earliest["inflow_kl"] or 1000.0
            base_metered = earliest["metered_consumption_kl"] or (base_inflow * 0.85)
            base_nf = earliest["night_flow_kl_h"] or (base_inflow / 24.0 * 0.45)

            for d in range(1, 29):
                dt = earliest_dt - timedelta(days=d)
                inf = round(max(10.0, base_inflow * rng.normal(1.0, 0.025)), 2)
                met = round(max(5.0, base_metered * rng.normal(1.0, 0.025)), 2)
                nf = round(min(inf / 24.0 * 0.9, max(1.0, base_nf * rng.normal(1.0, 0.03))), 2)
                extended.append({
                    "dma_id": dma_id,
                    "ts": iso_z(dt),
                    "inflow_kl": inf,
                    "metered_consumption_kl": met,
                    "night_flow_kl_h": nf,
                    "data_quality_flags": ["ok", SYNTHETIC_FLAG],
                    "is_synthetic": True,
                    "source": "synthetic_28d_generator",
                })
        return sorted(extended, key=lambda x: (x["dma_id"], x["ts"]))

    # ------------------------------------------------------------------
    def test_invalid_ingest(self) -> Dict[str, Any]:
        inv_path = self.data_dir / "samples" / "invalid_ingest.csv"
        rows = self._read_csv(inv_path)
        accepted, rejected = self.validate_and_ingest_metrics(rows, source="invalid_ingest_test", append=False)
        return {
            "total_rows": len(rows),
            "accepted": len(accepted),
            "rejected": len(rejected),
            "all_rejected": len(accepted) == 0 and len(rejected) == len(rows),
            "details": rejected,
        }

    # ------------------------------------------------------------------
    # Scenario replay A-E
    # ------------------------------------------------------------------
    def replay_scenario(self, scenario_id: str) -> Dict[str, Any]:
        sc = scenario_id.lower().strip().replace("scenario_", "").replace("scenario-", "")
        sc_dir = self.data_dir / "scenarios"
        summary: Dict[str, Any] = {"scenario": sc, "actions": []}

        if sc == "a":
            rows = self._read_csv(sc_dir / "scenario_a_billing_spike" / "dma_metrics_overlay.csv")
            acc, rej = self.validate_and_ingest_metrics(rows, source="scenario_a", append=True)
            summary["actions"].append(f"Ingested {len(acc)} billing_batch overlay row(s) ({len(rej)} rejected)")

        elif sc == "b":
            burst = self._read_csv(sc_dir / "scenario_b_report_flood" / "citizen_reports_burst.csv")
            for row in burst:
                self.citizen_reports.append(self._clean_report(row))
            self.reports_version += 1
            overlay = self._read_csv(sc_dir / "scenario_b_report_flood" / "dma_metrics_overlay.csv")
            acc, rej = self.validate_and_ingest_metrics(overlay, source="scenario_b", append=True)
            summary["actions"].append(
                f"Ingested {len(burst)} burst reports + {len(acc)} flat DMA metric row(s) ({len(rej)} rejected)"
            )

        elif sc == "c":
            payload = json.loads((sc_dir / "scenario_c_stale_pressure" / "pressure_feed_status.json").read_text(encoding="utf-8"))
            self._apply_pressure_feed_status(payload)
            summary["actions"].append("Applied Scenario C sensor status + overlay flags; kept last known values & timestamps")
            summary["global_ingest_status"] = payload.get("global_ingest_status")

        elif sc == "d":
            rows = self._read_csv(sc_dir / "scenario_d_combined_stress" / "dma_metrics_overlay.csv")
            acc, rej = self.validate_and_ingest_metrics(rows, source="scenario_d", append=True)
            summary["actions"].append(f"Ingested {len(acc)} combined heat-demand + leak row(s) ({len(rej)} rejected)")

        elif sc == "e":
            upd = json.loads((sc_dir / "scenario_e_case_closure" / "work_order_update.json").read_text(encoding="utf-8"))
            wo_id = upd.get("wo_id")
            if wo_id in self.work_orders:
                wo = self.work_orders[wo_id]
                # merge; preserve unchanged fields incl. assignee_role/owner
                prev_status = wo.get("status")
                for k in ("status", "closed_at", "resolution_code", "notes"):
                    if k in upd:
                        wo[k] = upd[k]
                wo["audit_history"].append({
                    "ts": upd.get("closed_at") or iso_z(REFERENCE_NOW),
                    "action": "scenario_e_closure",
                    "prev_status": prev_status,
                    "status": wo.get("status"),
                    "owner": wo.get("assignee_role") or "unassigned",
                    "resolution_code": upd.get("resolution_code"),
                    "notes": upd.get("notes", "Closed via Scenario E"),
                })
            norm = self._read_csv(sc_dir / "scenario_e_case_closure" / "dma_metrics_normalize.csv")
            acc, rej = self.validate_and_ingest_metrics(norm, source="scenario_e", append=True)
            summary["actions"].append(
                f"Merged WO update {wo_id} (owner preserved) + ingested {len(acc)} normalized metric row(s) ({len(rej)} rejected)"
            )
            summary["work_order"] = self.work_orders.get(wo_id)
        else:
            raise ValueError(f"Unknown scenario: {scenario_id!r}; expected one of A-E")

        if sc not in self.active_scenarios:
            self.active_scenarios.append(sc)
        self.data_version += 1
        return summary

    # ------------------------------------------------------------------
    def _apply_pressure_feed_status(self, payload: Dict[str, Any]) -> None:
        """Scenario C. Per-DMA degraded mode. Keep last known metrics + original ts."""
        overlay_ts = payload.get("ts") or iso_z(REFERENCE_NOW)
        # Scenario-C reference "now" for staleness delay = first overlay ts if present.
        sensor_now = iso_z(REFERENCE_NOW)
        for ov in payload.get("dma_metric_overlay", []):
            if ov.get("ts"):
                sensor_now = ov["ts"]
                break
        sensors = payload.get("sensors", [])
        for sensor in sensors:
            dma_id = sensor.get("dma_id")
            if dma_id not in self.dma_master:
                continue
            status = (sensor.get("feed_status") or sensor.get("status") or "stale").lower()
            if status not in ("live", "stale", "offline"):
                status = "stale"
            last_live_at = sensor.get("last_live_at")
            cur = self.pressure_feed_status.get(dma_id, {"dma_id": dma_id})
            last_obs_ts = self._last_metric_ts(dma_id)
            next_eta_ts, eta_mins = self._compute_next_eta(last_obs_ts)
            cur.update({
                "status": status,
                "last_live_at": last_live_at or cur.get("last_live_at"),
                "sensor_id": sensor.get("sensor_id") or cur.get("sensor_id"),
                "last_observation_ts": last_obs_ts,
                "next_expected_at": next_eta_ts,
                "eta_minutes": eta_mins,
                "overlay_ts": overlay_ts,
            })
            cur["delay_minutes"] = self._compute_delay_minutes(cur.get("last_live_at"), sensor_now, status)
            self.pressure_feed_status[dma_id] = cur

        # Apply flag-only overlay to last known metric row (values + original ts unchanged).
        for ov in payload.get("dma_metric_overlay", []):
            dma_id = ov.get("dma_id")
            if dma_id not in self.dma_master:
                continue
            flags = parse_flags(ov.get("data_quality_flags")) or ["stale"]
            last = self._last_real_metric(dma_id)
            if last is not None:
                merged = list(last["data_quality_flags"])
                for f in flags:
                    if f not in merged:
                        merged.append(f)
                last["data_quality_flags"] = merged
                last["flags_applied_at"] = ov.get("ts") or overlay_ts
            feed = self.pressure_feed_status.get(dma_id)
            if feed is not None:
                feed["flags"] = flags
                feed["overlay_ts"] = ov.get("ts") or overlay_ts

    def _last_real_metric(self, dma_id: str) -> Optional[Dict[str, Any]]:
        src = self.metrics_by_dma.get(dma_id)
        if src is None:
            src = sorted((r for r in self.dma_metrics if r["dma_id"] == dma_id), key=lambda x: x["ts"])
        rows = [r for r in src if not r.get("is_synthetic")]
        if not rows:
            rows = list(src)
        return rows[-1] if rows else None

    def _last_metric_ts(self, dma_id: str) -> Optional[str]:
        src = self.metrics_by_dma.get(dma_id)
        if src is not None:
            return src[-1]["ts"] if src else None
        rows = [r for r in self.dma_metrics if r["dma_id"] == dma_id]
        if not rows:
            return None
        return sorted(rows, key=lambda x: x["ts"])[-1]["ts"]

    @staticmethod
    def _compute_next_eta(last_obs_ts: Optional[str]) -> Tuple[Optional[str], Optional[int]]:
        if not last_obs_ts:
            return None, None
        try:
            dt = parse_utc(str(last_obs_ts))
            next_dt = dt.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
            while next_dt <= REFERENCE_NOW:
                next_dt += timedelta(days=1)
            eta_mins = max(0, int((next_dt - REFERENCE_NOW).total_seconds() // 60))
            return iso_z(next_dt), eta_mins
        except Exception:
            return None, None

    @staticmethod
    def _compute_delay_minutes(last_live_at: Any, overlay_ts: Any, status: str) -> Optional[int]:
        if status == "offline":
            return None
        try:
            last = parse_utc(str(last_live_at))
            now = parse_utc(str(overlay_ts)) if overlay_ts else REFERENCE_NOW
        except Exception:
            return None
        return max(0, int((now - last).total_seconds() // 60))

    # ------------------------------------------------------------------
    @staticmethod
    def _read_csv(path: Path) -> List[Dict[str, Any]]:
        if not path.exists():
            return []
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            return list(csv.DictReader(f))
