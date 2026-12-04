"""
AquaPulse Command — intelligence.

Four distinct, named, CPU-friendly intelligence roles + a dedicated Policy
Fusion layer + deterministic Fallback Ranker + bilingual (EN/BN) evidence-bound
explanations.

Roles (each emits score/evidence, all feed one fused ranking):
  1. temporal_nrw        — 28d baseline + CUSUM night-flow/NRW anomaly + artifact detection
  2. hydraulic_stress    — pressure events vs demand, work-order age, feed staleness
  3. citizen_reports     — NLP dedup (TF-IDF cosine + duplicate_of), landmark->DMA, ambiguity flag
  4. impact_constraints  — critical sites + SLA + crew limits (multi-criteria)

Safe wording: "suspected loss", "needs verification", "unusual pattern".
`illegal_connection_review` is a review category only — never a verdict.
No auto-dispatch, no billing/service change, no valve control.
"""
from __future__ import annotations

import logging
from datetime import timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import numpy as np
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.metrics.pairwise import cosine_similarity

from .ingestion import DataStore, REFERENCE_NOW, parse_utc

logger = logging.getLogger("aquapulse.intelligence")

POLICY_VERSION = "fusion-policy-v2.1.0"

ROLE_NAMES = ("temporal_nrw", "hydraulic_stress", "citizen_reports", "impact_constraints")

# Fusion weights (documented, tunable, versioned).
FUSION_WEIGHTS = {"temporal_nrw": 0.40, "hydraulic_stress": 0.25, "citizen_reports": 0.20, "impact_constraints": 0.15}


def _safe(fn, *args, **kwargs) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """Run a role; on any error return (None, error) for graceful degradation."""
    try:
        return fn(*args, **kwargs), None
    except Exception as e:  # noqa: BLE001 - resilience: one role down must not sink fusion
        logger.exception("Role %s failed", getattr(fn, "__name__", fn))
        return None, str(e)


class IntelligencePipeline:
    def __init__(self, store: DataStore):
        self.store = store
        self.disabled_roles: Set[str] = set()  # live resilience / fault injection
        self._reports_cache_ver: int = -1
        self._reports_cache: Dict[str, Dict[str, Any]] = {}
        self._reports_mapped_rows: List[Tuple[Dict[str, Any], Optional[str], bool]] = []
        self._fusion_cache_key: Optional[Tuple[Any, ...]] = None
        self._fusion_cache: List[Dict[str, Any]] = []

    def _get_dma_metrics(self, dma_id: str) -> List[Dict[str, Any]]:
        indexed = getattr(self.store, "metrics_by_dma", None)
        if indexed and dma_id in indexed:
            return [r for r in indexed[dma_id] if r.get("night_flow_kl_h") is not None]
        rows = [r for r in self.store.dma_metrics
                if r["dma_id"] == dma_id and r.get("night_flow_kl_h") is not None]
        return sorted(rows, key=lambda x: x["ts"])

    # ------------------------------------------------------------------
    # ROLE 1: Temporal / NRW Anomaly Detector (28d baseline + CUSUM)
    # ------------------------------------------------------------------
    def role_temporal_nrw(self, dma_id: str) -> Dict[str, Any]:
        rows = self._get_dma_metrics(dma_id)
        if not rows:
            return {"score": 0.0, "pattern": "no_data", "artifact": False, "nf_pct": 0.0,
                    "nrw_band": "unknown", "evidence": "No telemetry available", "last_ts": None}

        latest = rows[-1]
        baseline = [r for r in rows[:-1] if "billing_batch" not in r.get("data_quality_flags", [])] or rows[:-1]

        base_nf = float(np.median([r["night_flow_kl_h"] for r in baseline])) if baseline else float(latest["night_flow_kl_h"])
        inflow_vals = [r["inflow_kl"] for r in baseline if r.get("inflow_kl") is not None]
        base_inf = float(np.median(inflow_vals)) if inflow_vals else (latest.get("inflow_kl") or base_nf * 24.0)
        app_vals = [(r["inflow_kl"] - r["metered_consumption_kl"]) for r in baseline
                    if r.get("inflow_kl") is not None and r.get("metered_consumption_kl") is not None]
        base_app = float(np.median(app_vals)) if app_vals else 0.0

        latest_inf = latest.get("inflow_kl")
        latest_met = latest.get("metered_consumption_kl")
        latest_nf = float(latest["night_flow_kl_h"])

        nf_pct = ((latest_nf - base_nf) / max(base_nf, 1.0)) * 100.0
        inf_pct = ((latest_inf - base_inf) / max(abs(base_inf), 1.0)) * 100.0 if latest_inf is not None else 0.0
        if latest_inf is not None and latest_met is not None:
            app_loss = latest_inf - latest_met
        else:
            app_loss = base_app
        app_delta = app_loss - base_app

        # CUSUM on last 5 night-flow readings vs baseline
        cusum = 0.0
        for v in [r["night_flow_kl_h"] for r in rows[-5:]]:
            cusum = max(0.0, cusum + (v - base_nf) - 0.03 * base_nf)

        flags = latest.get("data_quality_flags", [])
        last_ts = latest["ts"]
        real_count = sum(1 for r in rows if not r.get("is_synthetic"))
        synth_count = len(rows) - real_count
        extra_metrics = {
            "observed_count": real_count,
            "synthetic_count": synth_count,
            "baseline_nf_kl_h": round(base_nf, 2),
            "baseline_inflow_kl": round(base_inf, 1),
            "baseline_app_loss_kl": round(base_app, 1),
            "latest_inflow_kl": round(float(latest_inf), 1) if latest_inf is not None else None,
            "latest_metered_kl": round(float(latest_met), 1) if latest_met is not None else None,
            "latest_night_flow_kl_h": round(latest_nf, 2),
            "latest_flags": flags,
            "latest_is_synthetic": bool(latest.get("is_synthetic")),
        }

        # Artifact detection (Scenario A): billing_batch + flat inflow -> negative apparent loss
        if "billing_batch" in flags or (app_loss < 0 and abs(inf_pct) < 5.0):
            return {
                "score": 0.12, "pattern": "billing_artifact", "artifact": True,
                "nf_pct": round(nf_pct, 1), "apparent_loss_kl": round(app_loss, 1),
                "nrw_band": "0-5 kL/day (billing artifact)",
                "evidence": f"Billing-batch signature: apparent loss {app_loss:.1f} kL (negative), inflow delta {inf_pct:+.1f}%; not physical loss",
                "last_ts": last_ts, "series": _series(rows), **extra_metrics,
            }

        # Multi-cause (Scenario D): heat demand surge + real leak
        if inf_pct > 12.0 and nf_pct > 10.0 and app_delta > 15.0:
            score = min(1.0, 0.55 + (nf_pct / 50.0) + (app_delta / 120.0))
            return {
                "score": round(score, 3), "pattern": "heat_demand_plus_leak", "artifact": False,
                "nf_pct": round(nf_pct, 1), "apparent_loss_kl": round(app_loss, 1),
                "nrw_band": f"{max(10, int(app_delta * 0.85))}-{max(20, int(app_delta * 1.15))} kL/day",
                "evidence": f"Multi-cause: inflow {inf_pct:+.1f}% (heat demand) AND night-flow {nf_pct:+.1f}% + apparent loss +{app_delta:.1f} kL; suspected loss, needs verification",
                "last_ts": last_ts, "series": _series(rows), **extra_metrics,
            }

        # Pure night-flow / physical-loss uplift
        if nf_pct >= 8.0 or cusum > base_nf * 0.12:
            score = min(1.0, 0.35 + (nf_pct / 40.0) + (max(0.0, app_delta) / 100.0))
            band = max(app_delta, 15.0)
            return {
                "score": round(score, 3), "pattern": "night_flow_uplift", "artifact": False,
                "nf_pct": round(nf_pct, 1), "apparent_loss_kl": round(app_loss, 1),
                "nrw_band": f"{max(10, int(band * 0.85))}-{max(20, int(band * 1.15))} kL/day",
                "evidence": f"Night-flow {nf_pct:+.1f}% vs 28d baseline; apparent loss {app_loss:.1f} kL/day (CUSUM {cusum:.1f}); suspected loss, needs verification",
                "last_ts": last_ts, "series": _series(rows), **extra_metrics,
            }

        return {
            "score": round(max(0.05, min(0.25, abs(nf_pct) / 40.0)), 3),
            "pattern": "stable_baseline", "artifact": False,
            "nf_pct": round(nf_pct, 1), "apparent_loss_kl": round(app_loss, 1),
            "nrw_band": "0-10 kL/day",
            "evidence": f"Night-flow {nf_pct:+.1f}% vs 28d baseline (within normal band); apparent loss {app_loss:.1f} kL/day",
            "last_ts": last_ts,
            "series": _series(rows), **extra_metrics,
        }

    # ------------------------------------------------------------------
    # ROLE 2: Hydraulic & Asset Stress Engine
    # ------------------------------------------------------------------
    def role_hydraulic_stress(self, dma_id: str) -> Dict[str, Any]:
        feed = self.store.pressure_feed_status.get(dma_id, {"status": "live", "delay_minutes": 0})
        e_idx = getattr(self.store, "events_by_dma", None)
        p_events = e_idx.get(dma_id, []) if e_idx else [e for e in self.store.pressure_events if e.get("dma_id") == dma_id]
        w_idx = getattr(self.store, "work_orders_by_dma", None)
        all_wos = w_idx.get(dma_id, []) if w_idx else [w for w in self.store.work_orders.values() if w.get("dma_id") == dma_id]
        open_wos = [w for w in all_wos if w.get("status") != "closed"]

        max_wo_age = 0
        wo_ids: List[str] = []
        for w in open_wos:
            wo_ids.append(w["wo_id"])
            try:
                opened = parse_utc(w.get("opened_at") or w.get("created_at"))
                max_wo_age = max(max_wo_age, max(0, (REFERENCE_NOW - opened).days))
            except Exception:
                pass

        # pressure events weighted by severity
        sev_w = {"low": 0.12, "medium": 0.2, "high": 0.28}
        p_score = min(0.5, sum(sev_w.get((e.get("severity") or "low").lower(), 0.15) for e in p_events))
        wo_score = min(0.5, (max_wo_age / 20.0) * 0.4 + (len(open_wos) * 0.1))
        score = round(min(1.0, p_score + wo_score), 3)

        return {
            "score": score,
            "feed_status": feed.get("status", "live"),
            "delay_minutes": feed.get("delay_minutes", 0),
            "last_live_at": feed.get("last_live_at"),
            "last_observation_ts": feed.get("last_observation_ts"),
            "overlay_ts": feed.get("overlay_ts"),
            "sensor_id": feed.get("sensor_id"),
            "open_work_orders": wo_ids,
            "max_wo_age_days": max_wo_age,
            "pressure_event_count": len(p_events),
            "pressure_events": [
                {
                    "event_id": e.get("event_id"),
                    "ts_start": e.get("ts_start"),
                    "ts_end": e.get("ts_end") or None,
                    "severity": e.get("severity"),
                    "pressure_kpa": self._to_float(e.get("pressure_kpa")),
                    "sensor_id": e.get("sensor_id"),
                    "feed_status": e.get("feed_status"),
                }
                for e in p_events[-6:]
            ],
            "work_orders": [
                {
                    "wo_id": w.get("wo_id"),
                    "type": w.get("type"),
                    "status": w.get("status"),
                    "priority_hint": w.get("priority_hint"),
                    "sla_hours_remaining": self._to_float(w.get("sla_hours_remaining")),
                    "assignee_role": w.get("assignee_role"),
                    "opened_at": w.get("opened_at"),
                    "closed_at": w.get("closed_at"),
                    "resolution_code": w.get("resolution_code"),
                    "notes": w.get("notes"),
                }
                for w in all_wos[-6:]
            ],
            "evidence": f"{len(p_events)} pressure event(s); {len(open_wos)} open WO(s) (oldest {max_wo_age}d); feed={feed.get('status','live')}",
        }

    # ------------------------------------------------------------------
    # ROLE 3: Citizen Report NLP, Gazetteer Mapping & Deduplication
    # ------------------------------------------------------------------
    def role_citizen_reports(self) -> Dict[str, Dict[str, Any]]:
        cur_ver = getattr(self.store, "reports_version", -1)
        if cur_ver >= 0 and self._reports_cache_ver == cur_ver and self._reports_cache:
            return self._reports_cache

        reports = self.store.citizen_reports
        mapped: Dict[str, List[Dict[str, Any]]] = {d: [] for d in self.store.dma_master}
        mapped_rows: List[Tuple[Dict[str, Any], Optional[str], bool]] = []
        ambiguous_count = 0

        for r in reports:
            dma_id, ambiguous = self._map_report_to_dma(r)
            mapped_rows.append((r, dma_id, ambiguous))
            if ambiguous:
                ambiguous_count += 1
                continue
            if dma_id and dma_id in mapped:
                mapped[dma_id].append(r)

        results: Dict[str, Any] = {}
        for dma_id, reps in mapped.items():
            if not reps:
                results[dma_id] = {"score": 0.0, "raw_count": 0, "unique_count": 0, "dup_ratio": 0.0,
                                   "evidence": "No citizen reports"}
                continue

            unique_idx = self._dedup_reports(reps)
            raw_n = len(reps)
            uniq_n = max(1, len(unique_idx))
            dup_ratio = round(1.0 - (uniq_n / raw_n), 2)
            # cap: viral duplicates alone cannot dominate physical telemetry
            score = round(min(0.85, 0.2 * uniq_n + 0.05 * min(raw_n, 6)), 3)
            results[dma_id] = {
                "score": score, "raw_count": raw_n, "unique_count": uniq_n, "dup_ratio": dup_ratio,
                "evidence": f"{raw_n} report(s) ({uniq_n} unique after NLP dedup, {int(dup_ratio * 100)}% duplicate/viral); suspected, needs verification",
            }
        results["_meta"] = {"ambiguous_count": ambiguous_count}  # type: ignore[assignment]
        self._reports_mapped_rows = mapped_rows
        self._reports_cache = results
        self._reports_cache_ver = cur_ver
        return results

    def _map_report_to_dma(self, r: Dict[str, Any]) -> Tuple[Optional[str], bool]:
        hint = r.get("dma_id_hint")
        if hint and hint in self.store.dma_master:
            return hint, False
        if hint and hint not in self.store.dma_master:
            # unknown DMA hint -> ambiguous, do not guess
            return None, True
        text_l = f"{r.get('text','')} {r.get('landmark') or ''}".lower()
        matches = set()
        for g in self.store.gazetteer:
            if any(alias and alias in text_l for alias in g.get("alias_list", [])):
                matches.add(g.get("dma_id"))
        matches = {m for m in matches if m in self.store.dma_master}
        if len(matches) == 1:
            return next(iter(matches)), False
        if len(matches) == 0:
            return None, True  # no landmark match -> flag for review, don't guess
        return None, True  # ambiguous -> flag for review

    @staticmethod
    def _dedup_reports(reps: List[Dict[str, Any]]) -> List[int]:
        texts = [str(r.get("text", "")) for r in reps]
        unique_idx: List[int] = []
        n = len(texts)
        if n == 1:
            return [0]
        sim = None
        try:
            vec = TfidfVectorizer(ngram_range=(1, 2), min_df=1)
            mat = vec.fit_transform(texts)
            sim = cosine_similarity(mat)
        except Exception:
            sim = None  # empty vocabulary etc. -> rely on explicit duplicate_of only

        seen: Set[int] = set()
        for i, r in enumerate(reps):
            if i in seen:
                continue
            if r.get("duplicate_of"):
                continue
            unique_idx.append(i)
            if sim is not None:
                for j in range(i + 1, n):
                    if sim[i, j] >= 0.65:
                        seen.add(j)
        return unique_idx or [0]

    # ------------------------------------------------------------------
    # ROLE 4: Impact & Operational Constraint Ranker
    # ------------------------------------------------------------------
    def role_impact_constraints(self, dma_id: str) -> Dict[str, Any]:
        s_idx = getattr(self.store, "sites_by_dma", None)
        sites = s_idx.get(dma_id, []) if s_idx else [s for s in self.store.critical_sites if s.get("dma_id") == dma_id]
        avail_crews = [c for c in self.store.crews if str(c.get("status", c.get("availability", ""))).lower() == "available"]
        site_bonus = min(0.4, len(sites) * 0.2)
        site_names = [f"{s.get('site_type','site')} ({s.get('name', s.get('site_id'))})" for s in sites]

        # SLA pressure from open work orders
        sla_urgent = 0
        w_idx = getattr(self.store, "work_orders_by_dma", None)
        dma_wos = w_idx.get(dma_id, []) if w_idx else self.store.work_orders.values()
        for w in dma_wos:
            if w.get("dma_id") == dma_id and w.get("status") != "closed":
                try:
                    if float(w.get("sla_hours_remaining") or 9999) < 24:
                        sla_urgent += 1
                except (ValueError, TypeError):
                    pass

        score = round(min(1.0, 0.3 + site_bonus + 0.1 * sla_urgent), 3)
        return {
            "score": score,
            "critical_sites": site_names,
            "critical_sites_detail": [
                {
                    "site_id": s.get("site_id"),
                    "name": s.get("name"),
                    "site_type": s.get("site_type"),
                    "lat": self._to_float(s.get("lat")),
                    "lon": self._to_float(s.get("lon")),
                }
                for s in sites
            ],
            "available_crews": [c["crew_id"] for c in avail_crews],
            "crew_constrained": len(avail_crews) <= 1,
            "sla_urgent_open": sla_urgent,
            "evidence": f"{len(sites)} critical site(s) ({', '.join(site_names) or 'none'}); {len(avail_crews)} crew(s) available ({', '.join(c['crew_id'] for c in avail_crews) or 'none'}); {sla_urgent} SLA-urgent open WO(s); suspected, needs verification",
        }

    # ------------------------------------------------------------------
    # MANDATORY POLICY FUSION LAYER
    # ------------------------------------------------------------------
    def run_fusion(self) -> List[Dict[str, Any]]:
        if "fusion" in self.disabled_roles:
            return self.deterministic_fallback_rank()
        key = (
            getattr(self.store, "data_version", -1),
            len(self.store.dma_metrics),
            len(self.store.citizen_reports),
            len(self.store.pressure_events),
            len(self.store.work_orders),
            tuple(sorted(self.disabled_roles)),
        )
        if self._fusion_cache_key == key and self._fusion_cache:
            return [dict(item) for item in self._fusion_cache]
        try:
            ranked = self._run_fusion_inner()
            self._fusion_cache_key = key
            self._fusion_cache = ranked
            return [dict(item) for item in ranked]
        except Exception:  # noqa: BLE001 - never let the queue die
            logger.exception("Fusion failed; returning deterministic fallback ranking")
            return self.deterministic_fallback_rank()

    def _run_fusion_inner(self) -> List[Dict[str, Any]]:
        nlp_all: Dict[str, Any] = {}
        if "citizen_reports" not in self.disabled_roles:
            nlp_all, _ = _safe(self.role_citizen_reports)
            nlp_all = nlp_all or {}

        ranked: List[Dict[str, Any]] = []
        for dma_id, meta in self.store.dma_master.items():
            degraded_reasons: List[str] = []
            used_fallback = False

            # Role 1
            if "temporal_nrw" in self.disabled_roles:
                r1 = self._role_stub("temporal_nrw")
                degraded_reasons.append("temporal_nrw_offline"); used_fallback = True
            else:
                r1, err = _safe(self.role_temporal_nrw, dma_id)
                if r1 is None:
                    r1 = self._role_stub("temporal_nrw"); degraded_reasons.append("temporal_nrw_error"); used_fallback = True

            # Role 2
            if "hydraulic_stress" in self.disabled_roles:
                r2 = self._role_stub("hydraulic_stress")
                degraded_reasons.append("hydraulic_stress_offline"); used_fallback = True
            else:
                r2, err = _safe(self.role_hydraulic_stress, dma_id)
                if r2 is None:
                    r2 = self._role_stub("hydraulic_stress"); degraded_reasons.append("hydraulic_stress_error"); used_fallback = True

            # Role 3
            if "citizen_reports" in self.disabled_roles:
                r3 = self._role_stub("citizen_reports", "Citizen NLP role offline"); degraded_reasons.append("citizen_reports_offline"); used_fallback = True
            else:
                r3 = nlp_all.get(dma_id) or self._role_stub("citizen_reports", "No reports")

            # Role 4
            if "impact_constraints" in self.disabled_roles:
                r4 = self._role_stub("impact_constraints"); degraded_reasons.append("impact_constraints_offline"); used_fallback = True
            else:
                r4, err = _safe(self.role_impact_constraints, dma_id)
                if r4 is None:
                    r4 = self._role_stub("impact_constraints"); degraded_reasons.append("impact_constraints_error"); used_fallback = True

            # ---- Policy fusion ----
            priority_score = (
                FUSION_WEIGHTS["temporal_nrw"] * r1["score"]
                + FUSION_WEIGHTS["hydraulic_stress"] * r2["score"]
                + FUSION_WEIGHTS["citizen_reports"] * r3["score"]
                + FUSION_WEIGHTS["impact_constraints"] * r4["score"]
            )
            confidence = 0.88
            review_required = False
            conflict_note = "Signals aligned"
            next_step = "Acoustic crew verify before excavation (no auto-dispatch)"

            # Policy 1: Billing artifact (Scenario A) -> not physical loss
            if r1.get("artifact"):
                priority_score = min(priority_score, 0.25)
                confidence = 0.55
                review_required = True
                conflict_note = "Billing-cycle artifact (negative apparent loss, flat inflow); NOT a leak; do not dispatch leak crew"
                next_step = "NRW analyst: verify billing batch export before any field dispatch"

            # Policy 2: Report flood vs flat SCADA (Scenario B) -> verification-first
            elif r3.get("raw_count", 0) >= 4 and r1.get("pattern") == "stable_baseline":
                priority_score = min(priority_score, 0.62)
                confidence = 0.48
                review_required = True
                conflict_note = f"Signal conflict: {r3['raw_count']} report(s) ({r3['unique_count']} unique after dedup) while DMA night-flow is flat"
                next_step = "Verification-first: call local contact / spot-check pressure before dispatching night crew"

            # Policy 3: Stale / offline pressure feed (Scenario C) -> per-DMA degraded mode
            feed_status = r2.get("feed_status", "live")
            if feed_status in ("stale", "offline"):
                degraded_reasons.append(f"pressure_feed_{feed_status}")
                confidence = min(confidence, 0.45 if feed_status == "stale" else 0.30)
                review_required = True
                conflict_note = (
                    f"Degraded mode: pressure feed {feed_status} "
                    f"(last live: {r2.get('last_live_at')}; last observation: {r2.get('last_observation_ts')}; "
                    f"delay: {r2.get('delay_minutes')} min). High certainty suppressed; human review."
                )

            # data-quality flags on latest metric
            last_flags = self._last_flags(dma_id)
            if "stale" in last_flags or "estimated" in last_flags or "interpolated" in last_flags:
                degraded_reasons.append("metric_flags_" + "+".join(sorted(set(last_flags))))
                confidence = min(confidence, 0.55)
                review_required = True

            # Policy 4: Fallback ranker when a core role is unavailable
            if used_fallback:
                confidence = min(confidence, 0.40)
                review_required = True
                next_step = "Manual review required (fallback ranker active; no auto-dispatch)"

            # never show high certainty on stale/missing data
            if degraded_reasons:
                confidence = min(confidence, 0.55)

            pattern_label = r1.get("pattern", "unknown")
            if r3.get("raw_count", 0) >= 3 and r1.get("pattern") == "night_flow_uplift":
                pattern_label = "night_flow_uplift + report_cluster"
            elif r3.get("raw_count", 0) >= 4 and r1.get("pattern") == "stable_baseline":
                pattern_label = "report_flood_unconfirmed"
            elif r1.get("pattern") == "heat_demand_plus_leak":
                pattern_label = "heat_demand_plus_leak (multi-cause)"

            pop_val = self._to_float(meta.get("population_est"))
            ranked.append({
                "dma_id": dma_id,
                "dma_name": meta.get("name", dma_id),
                "zone_code": meta.get("zone_code"),
                "centroid_lat": self._to_float(meta.get("centroid_lat")),
                "centroid_lon": self._to_float(meta.get("centroid_lon")),
                "population_est": int(pop_val) if pop_val is not None else None,
                "pipe_km_est": self._to_float(meta.get("pipe_km_est")),
                "parent_dma_id": meta.get("parent_dma_id") or None,
                "priority_score": round(priority_score, 3),
                "confidence": round(confidence, 2),
                "confidence_band": "HIGH" if confidence >= 0.75 else ("MEDIUM" if confidence >= 0.50 else "LOW"),
                "review_required": review_required,
                "degraded_mode": len(degraded_reasons) > 0,
                "degraded_reasons": sorted(set(degraded_reasons)),
                "fallback_ranker": used_fallback,
                "pattern": pattern_label,
                "conflict_note": conflict_note,
                "next_step": next_step,
                "nrw_band": r1.get("nrw_band", "unknown"),
                "policy_version": POLICY_VERSION,
                "fusion_weights": FUSION_WEIGHTS,
                "weights": {"loss": 0.40, "stress": 0.25, "reports": 0.20, "impact": 0.15},
                "factors": {
                    "loss": round(float(r1.get("score", 0.0)), 3),
                    "stress": round(float(r2.get("score", 0.0)), 3),
                    "reports": round(float(r3.get("score", 0.0)), 3),
                    "impact": round(float(r4.get("score", 0.0)), 3),
                },
                "roles": {"temporal_nrw": r1, "hydraulic_stress": r2, "citizen_reports": r3, "impact_constraints": r4},
                "bangla_alert": self._build_bangla_alert(dma_id, r1, r2, r3, confidence, next_step),
                # honest disclaimer
                "disclaimer": "Suspected loss, needs verification. Not proof of wrongdoing; suspected loss needs verification; no automatic billing/service/valve action; human-owned case.",
            })

        ranked.sort(key=lambda x: x["priority_score"], reverse=True)
        for idx, item in enumerate(ranked, start=1):
            item["rank"] = idx
        return ranked

    # ------------------------------------------------------------------
    # Deterministic FALLBACK RANKER (model service unavailable / role down)
    # ------------------------------------------------------------------
    def deterministic_fallback_rank(self) -> List[Dict[str, Any]]:
        ranked: List[Dict[str, Any]] = []
        for dma_id, meta in self.store.dma_master.items():
            try:
                r1 = self.role_temporal_nrw(dma_id)
            except Exception:
                r1 = {"score": 0.0, "nf_pct": 0.0, "nrw_band": "unknown", "pattern": "no_data"}
            nf = r1.get("nf_pct", 0.0) or 0.0
            open_wos = [w for w in self.store.work_orders.values() if w.get("dma_id") == dma_id and w.get("status") != "closed"]
            n_reports = sum(1 for r in self.store.citizen_reports if (r.get("dma_id_hint") == dma_id))
            sites = sum(1 for s in self.store.critical_sites if s.get("dma_id") == dma_id)
            score = round(0.05 * max(0.0, nf) + 0.1 * len(open_wos) + 0.03 * n_reports + 0.05 * sites, 3)
            pop_val = self._to_float(meta.get("population_est"))
            ranked.append({
                "dma_id": dma_id, "dma_name": meta.get("name", dma_id),
                "zone_code": meta.get("zone_code"),
                "centroid_lat": self._to_float(meta.get("centroid_lat")),
                "centroid_lon": self._to_float(meta.get("centroid_lon")),
                "population_est": int(pop_val) if pop_val is not None else None,
                "pipe_km_est": self._to_float(meta.get("pipe_km_est")),
                "priority_score": score, "confidence": 0.30, "confidence_band": "LOW",
                "review_required": True, "degraded_mode": True,
                "degraded_reasons": ["fallback_ranker_active"], "fallback_ranker": True,
                "pattern": "fallback_heuristic", "conflict_note": "Model service unavailable; deterministic fallback ranker; human review required",
                "next_step": "Manual review required; no auto-dispatch", "nrw_band": r1.get("nrw_band", "unknown"),
                "policy_version": POLICY_VERSION, "fusion_weights": FUSION_WEIGHTS,
                "roles": {}, "bangla_alert": f"{dma_id}: বিকল্প (fallback) পদ্ধতিতে অগ্রাধিকার; মানব পর্যালোচনা প্রয়োজন।",
                "disclaimer": "Fallback ranker. Suspected, needs verification. No automatic action.",
            })
        ranked.sort(key=lambda x: x["priority_score"], reverse=True)
        for idx, item in enumerate(ranked, start=1):
            item["rank"] = idx
        return ranked

    # ------------------------------------------------------------------
    def _last_flags(self, dma_id: str) -> List[str]:
        rows = getattr(self.store, "metrics_by_dma", {}).get(dma_id)
        if rows is None:
            rows = sorted((r for r in self.store.dma_metrics if r["dma_id"] == dma_id), key=lambda x: x["ts"])
        if not rows:
            return []
        return rows[-1].get("data_quality_flags", [])

    @staticmethod
    def _role_stub(name: str, evidence: str = "Role offline; fused remaining roles") -> Dict[str, Any]:
        base = {"score": 0.0, "evidence": evidence, "role_unavailable": True}
        if name == "temporal_nrw":
            base.update({"pattern": "role_unavailable", "artifact": False, "nf_pct": 0.0, "nrw_band": "unknown"})
        elif name == "hydraulic_stress":
            base.update({"feed_status": "unknown", "delay_minutes": 0, "last_live_at": None,
                         "last_observation_ts": None, "overlay_ts": None, "open_work_orders": [], "max_wo_age_days": 0})
        elif name == "citizen_reports":
            base.update({"raw_count": 0, "unique_count": 0, "dup_ratio": 0.0})
        elif name == "impact_constraints":
            base.update({"critical_sites": [], "available_crews": [], "crew_constrained": True, "sla_urgent_open": 0})
        return base

    @staticmethod
    def _to_float(v: Any) -> Optional[float]:
        try:
            return float(v) if v not in (None, "", "null") else None
        except (ValueError, TypeError):
            return None

    # ------------------------------------------------------------------
    # Bilingual evidence-bound explanation (template bound to stored metrics; no invented readings)
    # ------------------------------------------------------------------
    @staticmethod
    def _build_bangla_alert(dma_id: str, r1: Dict, r2: Dict, r3: Dict, conf: float, next_step: str) -> str:
        conf_bn = "উচ্চ" if conf >= 0.75 else ("মাঝারি" if conf >= 0.50 else "কম")
        delay = r2.get("delay_minutes", 0) or 0
        delay_txt = (
            f" পানির চাপ মাপার সেন্সর থেকে তথ্য আসতে {delay} মিনিট দেরি হচ্ছে ({r2.get('feed_status')})।"
            if r2.get("feed_status") in ("stale", "offline") else ""
        )
        return (
            f"{dma_id} এলাকায় নাগরিক অভিযোগ {r3.get('raw_count', 0)}টি (যাচাইকৃত ইউনিক {r3.get('unique_count', 0)}টি)। "
            f"রাতের পানির প্রবাহ স্বাভাবিকের চেয়ে {r1.get('nf_pct', 0):+.1f}% পরিবর্তিত হয়েছে।{delay_txt} "
            f"এটি সন্দেহজনক ক্ষতি; যাচাই প্রয়োজন। "
            f"তাই এই মূল্যায়নের ওপর আস্থা {conf_bn} ({int(conf * 100)}%)। "
            f"পরবর্তী নিরাপদ পদক্ষেপ: {next_step}।"
        )


def _series(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    out = []
    for r in rows[-12:]:
        inf = r.get("inflow_kl"); met = r.get("metered_consumption_kl")
        out.append({
            "ts": r["ts"],
            "night_flow_kl_h": round(float(r["night_flow_kl_h"]), 2),
            "inflow_kl": round(float(inf), 1) if inf is not None else None,
            "metered_consumption_kl": round(float(met), 1) if met is not None else None,
            "apparent_loss_kl": round(float(inf - met), 1) if (inf is not None and met is not None) else None,
            "flags": r.get("data_quality_flags", []),
            "generated": bool(r.get("is_synthetic")),
        })
    return out
