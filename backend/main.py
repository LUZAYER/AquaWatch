"""
AquaPulse Command — FastAPI app.

Operator API + Scenario A-E replay + human-owned case audit + invalid-ingest
hygiene + per-DMA degraded mode + fallback ranker + Prometheus /metrics +
health. Safe wording; no auto-dispatch / no billing / no valve control.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from pydantic import BaseModel, Field

from .auth import (
    ADMIN_PERMISSION, CASE_PERMISSIONS, FAULT_PERMISSION, INGEST_PERMISSION, PUBLIC_QUEUE, RESOLUTION_CODES, ROLES, SCENARIO_PERMISSION,
    PrefsRequest, RegisterRequest, LoginRequest, SECRET_FROM_ENV, create_token,
    current_user_or_public, get_current_user, init_user_store, require_role, _store,
)
from .ingestion import DataStore, iso_z, redact_pii, REFERENCE_NOW
from .intelligence import POLICY_VERSION, ROLE_NAMES, IntelligencePipeline
from .models import CASE_ACTIONS, CASE_STATUS_MAP, CaseDatabase, CaseTransition
from .validation import evaluate_offline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("aquapulse.api")

ROOT = Path(__file__).resolve().parent.parent
DATA_PACK_DIR = Path(os.environ.get("AQUAPULSE_DATA_PACK", ROOT / "data" / "Data_Pack"))
FRONTEND_FILE = ROOT / "frontend" / "index.html"
DB_URL = os.environ.get("AQUAPULSE_DB_URL", f"sqlite:///{ROOT / 'aquapulse_cases.db'}")

store = DataStore(DATA_PACK_DIR)
pipeline = IntelligencePipeline(store)
case_db = CaseDatabase(DB_URL)

# ---- Prometheus metrics ----
REQUEST_COUNT = Counter("aquapulse_http_requests_total", "Total HTTP requests", ["method", "path", "status"])
REQUEST_LATENCY = Histogram("aquapulse_http_latency_seconds", "Request latency seconds", ["path"])
FUSION_RUNS = Counter("aquapulse_fusion_runs_total", "Total fusion rankings computed")
FUSION_FALLBACK = Counter("aquapulse_fusion_fallback_total", "Fusion runs using fallback ranker")
CASE_TRANSITIONS = Counter("aquapulse_case_transitions_total", "Total case workflow transitions", ["action"])
SCENARIO_REPLAYS = Counter("aquapulse_scenario_replays_total", "Total scenario replays", ["scenario"])
INGEST_ACCEPTED = Counter("aquapulse_ingest_accepted_total", "Ingest rows accepted", ["source"])
INGEST_REJECTED = Counter("aquapulse_ingest_rejected_total", "Ingest rows rejected", ["source"])
ROLE_EXECUTIONS = Counter("aquapulse_role_executions_total", "Role executions", ["role"])
DEGRADED_TOTAL = Counter("aquapulse_degraded_mode_total", "DMA emissions in degraded mode", ["reason"])

# Patch: instrument role executions via wrapping (kept simple; counters inc in fusion path indirectly)
VALID_ROLES = set(ROLE_NAMES) | {"fusion"}


DATA_SCALE_DEFAULT = os.environ.get(
    "AQUAPULSE_DATA_SCALE",
    "200k" if os.environ.get("AQUAPULSE_LOAD_50K", "1") == "1" else "starter",
).lower().strip()


def _total_records() -> int:
    return (
        len(store.dma_master)
        + len(store.dma_metrics)
        + len(store.citizen_reports)
        + len(store.work_orders)
        + len(store.pressure_events)
        + len(store.critical_sites)
        + len(store.gazetteer)
        + len(store.crews)
    )


def _sync_all_possible_cases() -> int:
    """Ensure SQLite cases include all DMA cases, all work-order cases, and ambiguous report triage cases."""
    items: List[Dict[str, Any]] = []
    # 1. Per-DMA priority investigation cases
    for dma_id in store.dma_master:
        items.append({"case_id": f"CASE-{dma_id}", "dma_id": dma_id, "status": "open", "owner": "unassigned"})

    # 2. All work-order-backed cases (work_orders.csv + scale pack)
    for wo_id, wo in store.work_orders.items():
        items.append({
            "case_id": f"CASE-{wo_id}",
            "dma_id": wo.get("dma_id") or "UNMAPPED",
            "status": wo.get("status") or "open",
            "owner": wo.get("assignee_role") or "unassigned",
            "created_at": wo.get("opened_at"),
            "updated_at": wo.get("closed_at") or wo.get("opened_at"),
            "initial_action": "imported_work_order",
            "notes": wo.get("notes") or f"{wo.get('type', 'work_order')} ({wo_id})",
            "resolution_code": wo.get("resolution_code") or None,
        })

    # 3. Unmapped / ambiguous citizen-report triage cases (by channel)
    pipeline.role_citizen_reports()
    ambig_by_chan: Dict[str, int] = {}
    for r, _dma, ambiguous in pipeline._reports_mapped_rows:
        if ambiguous:
            ch = str(r.get("channel") or "unknown")
            ambig_by_chan[ch] = ambig_by_chan.get(ch, 0) + 1
    for ch, cnt in ambig_by_chan.items():
        items.append({
            "case_id": f"CASE-TRIAGE-{ch.upper()}",
            "dma_id": "UNMAPPED",
            "status": "open",
            "owner": "unassigned",
            "initial_action": "triage_flagged",
            "notes": f"{cnt} unmapped/ambiguous citizen report(s) on channel '{ch}' awaiting landmark review",
        })

    return case_db.sync_initial_cases(items)


@asynccontextmanager
async def lifespan(app: FastAPI):
    users = init_user_store(str(os.environ.get("AQUAPULSE_AUTH_DB", ROOT / "aquapulse_auth.db")))
    bootstrap_user = os.environ.get("AQUAPULSE_ADMIN_USER", "").strip()
    bootstrap_pass = os.environ.get("AQUAPULSE_ADMIN_PASSWORD", "")
    if bootstrap_user and bootstrap_pass and users.get_user(bootstrap_user) is None:
        users.create_user(bootstrap_user, bootstrap_pass, "admin")
        logger.info("Bootstrap admin created from env: %s", bootstrap_user)
    stats = store.load_baseline(scale=DATA_SCALE_DEFAULT)
    logger.info("Baseline loaded (scale=%s): %s", DATA_SCALE_DEFAULT, stats)
    logger.info("Auth secret from env: %s", SECRET_FROM_ENV)
    try:
        added_cases = _sync_all_possible_cases()
        logger.info("Synced all possible cases (+%s new, total=%s)", added_cases, len(case_db.all_cases()))
        pipeline.run_fusion()
    except Exception as e:  # noqa: BLE001
        logger.warning("Startup case/queue warmup skipped (%s)", e)
    yield


app = FastAPI(title="AquaPulse Command Platform", version="1.0.0", lifespan=lifespan)
VENDOR_DIR = ROOT / "frontend" / "vendor"
if VENDOR_DIR.exists():
    app.mount("/vendor", StaticFiles(directory=str(VENDOR_DIR)), name="vendor")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=1)


@app.middleware("http")
async def observe_requests(request: Request, call_next):
    start = time.perf_counter()
    try:
        response = await call_next(request)
    except Exception:
        REQUEST_COUNT.labels(request.method, request.url.path, "500").inc()
        REQUEST_LATENCY.labels(request.url.path).observe(time.perf_counter() - start)
        raise
    elapsed = time.perf_counter() - start
    REQUEST_COUNT.labels(request.method, request.url.path, str(response.status_code)).inc()
    REQUEST_LATENCY.labels(request.url.path).observe(elapsed)
    return response


# ------------------------------------------------------------------
# API models
# ------------------------------------------------------------------
class IngestMetricsPayload(BaseModel):
    rows: List[Dict[str, Any]] = Field(default_factory=list)
    source: str = "api"


# ------------------------------------------------------------------
# UI + health + metrics
# ------------------------------------------------------------------
@app.get("/", response_class=HTMLResponse)
def serve_ui():
    if FRONTEND_FILE.exists():
        return FRONTEND_FILE.read_text(encoding="utf-8")
    return "<h1>AquaPulse API Running</h1><p>Place frontend/index.html to load Operator UI.</p>"


@app.get("/health")
def health():
    return {
        "status": "ok",
        "policy_version": POLICY_VERSION,
        "reference_now_utc": iso_z(REFERENCE_NOW),
        "dataset_mode": store.dataset_scale,
        "total_records": _total_records(),
        "dmas_loaded": len(store.dma_master),
        "metrics_total": len(store.dma_metrics),
        "synthetic_baseline_rows": sum(1 for r in store.dma_metrics if r.get("is_synthetic")),
        "active_scenarios": store.active_scenarios,
        "disabled_roles": sorted(pipeline.disabled_roles),
        "rejected_ingest_count": len(store.rejected_ingest_log),
        "case_count": len(case_db.all_cases()),
        "safe_mode": "human-owned; no auto-dispatch; suspected loss needs verification",
    }


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


# ------------------------------------------------------------------
# Ranked queue (fusion)
# ------------------------------------------------------------------
_QUEUE_JSON_CACHE: Dict[str, Any] = {"key": None, "bytes": b""}
_QUEUE_CACHE_LOCK = threading.Lock()


@app.get("/api/queue")
def get_ranked_queue(user: dict | None = Depends(current_user_or_public)):
    if not PUBLIC_QUEUE and user is None:
        raise HTTPException(status_code=401, detail="Not authenticated", headers={"WWW-Authenticate": "Bearer"})
    FUSION_RUNS.inc()
    for r in ROLE_NAMES:
        ROLE_EXECUTIONS.labels(r).inc()

    cache_key = (
        store.data_version,
        case_db.version,
        tuple(sorted(pipeline.disabled_roles)),
        len(store.dma_metrics),
        len(store.citizen_reports),
        len(store.pressure_events),
        len(store.work_orders),
        len(store.crews),
    )
    if _QUEUE_JSON_CACHE["key"] == cache_key and _QUEUE_JSON_CACHE["bytes"]:
        now_b = datetime.now(timezone.utc).isoformat().encode()
        return Response(content=_QUEUE_JSON_CACHE["bytes"].replace(b"__GEN_AT__", now_b, 1), media_type="application/json")

    with _QUEUE_CACHE_LOCK:
        if _QUEUE_JSON_CACHE["key"] == cache_key and _QUEUE_JSON_CACHE["bytes"]:
            now_b = datetime.now(timezone.utc).isoformat().encode()
            return Response(content=_QUEUE_JSON_CACHE["bytes"].replace(b"__GEN_AT__", now_b, 1), media_type="application/json")

        queue = pipeline.run_fusion()
        db_readonly = False
        case_map: Dict[str, Dict[str, Any]] = {}
        try:
            case_map = case_db.ensure_cases_bulk([(f"CASE-{item['dma_id']}", item["dma_id"]) for item in queue])
        except Exception as e:  # noqa: BLE001 - DB issue -> read-only snapshot fallback
            db_readonly = True
            logger.warning("Case DB unavailable (%s); serving read-only fallback", e)

        for item in queue:
            if item.get("fallback_ranker"):
                FUSION_FALLBACK.inc()
            for reason in item.get("degraded_reasons", []):
                DEGRADED_TOTAL.labels(reason).inc()
            cid = f"CASE-{item['dma_id']}"
            item["case"] = case_map.get(cid) or {
                "case_id": cid, "dma_id": item["dma_id"], "status": "open",
                "owner": "unassigned", "audit": [], "readonly": db_readonly,
            }
        available = [c for c in store.crews if c.get("status") == "available"]
        capacity = {
            "crews_total": len(store.crews),
            "crews_available": len(available),
            "jobs_capacity": sum(int(c.get("max_jobs_per_shift") or 1) for c in available),
            "crews": [
                {
                    "crew_id": c.get("crew_id"),
                    "crew_name": c.get("crew_name"),
                    "crew_type": c.get("crew_type"),
                    "assignee_role": c.get("assignee_role"),
                    "shift": c.get("shift"),
                    "shift_start": c.get("shift_start"),
                    "shift_end": c.get("shift_end"),
                    "status": c.get("status"),
                    "zone_code": c.get("base_zone_code"),
                    "max_jobs_per_shift": int(c.get("max_jobs_per_shift") or 1),
                }
                for c in store.crews
            ],
        }
        payload = {
            "generated_at": "__GEN_AT__",
            "reference_now_utc": iso_z(REFERENCE_NOW),
            "policy_version": POLICY_VERSION,
            "fusion_weights": {"temporal_nrw": 0.40, "hydraulic_stress": 0.25, "citizen_reports": 0.20, "impact_constraints": 0.15},
            "active_scenarios": store.active_scenarios,
            "disabled_roles": sorted(pipeline.disabled_roles),
            "degraded_count": sum(1 for i in queue if i["degraded_mode"]),
            "review_required_count": sum(1 for i in queue if i["review_required"]),
            "db_readonly": db_readonly,
            "dataset_mode": store.dataset_scale,
            "total_records": _total_records(),
            "capacity": capacity,
            "queue": queue,
        }
        raw_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if not db_readonly:
            _QUEUE_JSON_CACHE["key"] = cache_key
            _QUEUE_JSON_CACHE["bytes"] = raw_bytes
        now_b = datetime.now(timezone.utc).isoformat().encode()
        return Response(content=raw_bytes.replace(b"__GEN_AT__", now_b, 1), media_type="application/json")


@app.get("/api/map")
def get_map(user: dict = Depends(get_current_user)):
    pipeline.role_citizen_reports()
    mapped_all = pipeline._reports_mapped_rows
    recent_reports = sorted(mapped_all, key=lambda x: str(x[0].get("ts") or ""), reverse=True)[:250]
    mapped_reports = [
        {
            "report_id": r.get("report_id"),
            "ts": r.get("ts"),
            "channel": r.get("channel"),
            "text": redact_pii(str(r.get("text") or "")),
            "language": r.get("language"),
            "landmark": r.get("landmark"),
            "dma_id_hint": r.get("dma_id_hint"),
            "mapped_dma_id": mapped_dma,
            "ambiguous": ambiguous,
            "lat": r.get("lat"),
            "lon": r.get("lon"),
            "duplicate_of": r.get("duplicate_of"),
        }
        for r, mapped_dma, ambiguous in recent_reports
    ]
    recent_pe = sorted(store.pressure_events, key=lambda x: str(x.get("ts_start") or ""), reverse=True)[:200]
    recent_wo = sorted(store.work_orders.values(), key=lambda x: str(x.get("opened_at") or ""), reverse=True)[:200]
    return {
        "dmas": list(store.dma_master.values()),
        "boundaries": store.boundaries,
        "critical_sites": store.critical_sites,
        "pressure_events": recent_pe,
        "work_orders": recent_wo,
        "landmarks": [
            {
                "landmark_id": g.get("landmark_id"),
                "landmark": g.get("landmark"),
                "dma_id": g.get("dma_id"),
                "lat": pipeline._to_float(g.get("lat")),
                "lon": pipeline._to_float(g.get("lon")),
                "aliases": g.get("aliases"),
            }
            for g in store.gazetteer
        ],
        "citizen_reports": mapped_reports,
        "pressure_feed_status": list(store.pressure_feed_status.values()),
        "total_counts": {
            "dmas": len(store.dma_master),
            "citizen_reports": len(store.citizen_reports),
            "pressure_events": len(store.pressure_events),
            "work_orders": len(store.work_orders),
        },
    }


# ------------------------------------------------------------------
# Case workflow (human-owned + audit)
# ------------------------------------------------------------------
def _case_kind(case_id: str) -> str:
    if case_id.startswith("CASE-WO-"):
        return "wo"
    if case_id.startswith("CASE-TRIAGE-"):
        return "triage"
    return "dma"


@app.get("/api/cases")
def list_cases(
    q: str | None = None,
    status: str | None = None,
    kind: str | None = None,
    dma_id: str | None = None,
    limit: int | None = None,
    offset: int = 0,
    user: dict = Depends(get_current_user),
):
    all_rows = case_db.all_cases()
    status_counts: Dict[str, int] = {}
    kind_counts: Dict[str, int] = {"dma": 0, "wo": 0, "triage": 0}
    for c in all_rows:
        st = c.get("status") or "open"
        status_counts[st] = status_counts.get(st, 0) + 1
        k = _case_kind(c["case_id"])
        kind_counts[k] = kind_counts.get(k, 0) + 1

    # Enrich with priority score from current fusion ranking for clean sorting
    ranked = pipeline.run_fusion()
    score_by_dma = {it["dma_id"]: it.get("priority_score", 0.0) for it in ranked}
    name_by_dma = {it["dma_id"]: it.get("dma_name", "") for it in ranked}

    q_l = (q or "").strip().lower()
    st_f = (status or "").strip().lower()
    kind_f = (kind or "").strip().lower()
    dma_f = (dma_id or "").strip()

    filtered = []
    for c in all_rows:
        ck = _case_kind(c["case_id"])
        if kind_f and kind_f != "all" and ck != kind_f:
            continue
        if st_f and st_f != "all" and (c.get("status") or "").lower() != st_f:
            continue
        if dma_f and c.get("dma_id") != dma_f:
            continue
        if q_l:
            dname = name_by_dma.get(c.get("dma_id") or "", "")
            audit_txt = " ".join(str(a.get("notes") or "") for a in (c.get("audit") or []))
            hay = f"{c['case_id']} {c.get('dma_id','')} {dname} {c.get('status','')} {c.get('owner','')} {audit_txt}".lower()
            if q_l not in hay:
                continue
        filtered.append(c)

    # Sort: active (non-closed) & highest DMA priority first, then most recently updated
    filtered.sort(
        key=lambda c: (
            0 if c.get("status") != "closed" else 1,
            -float(score_by_dma.get(c.get("dma_id") or "", 0.0)),
            c["case_id"],
        )
    )

    if limit is not None:
        safe_limit = max(1, min(limit, 500))
        safe_offset = max(0, offset)
        page = filtered[safe_offset:safe_offset + safe_limit]
    else:
        safe_limit = len(filtered)
        safe_offset = 0
        page = filtered

    return {
        "total": len(all_rows),
        "filtered_total": len(filtered),
        "status_counts": status_counts,
        "kind_counts": kind_counts,
        "limit": safe_limit,
        "offset": safe_offset,
        "cases": page,
    }


@app.get("/api/cases/export")
def export_cases(user: dict = Depends(get_current_user)):
    return case_db.export_audit()


@app.get("/api/cases/{case_id}")
def get_case(case_id: str, user: dict = Depends(get_current_user)):
    case = case_db.get_case(case_id)
    if case is None:
        raise HTTPException(status_code=404, detail="Case not found")
    return case


@app.get("/api/cases/{case_id}/audit")
def get_case_audit(case_id: str, user: dict = Depends(get_current_user)):
    case = case_db.get_case(case_id)
    if case is None:
        raise HTTPException(status_code=404, detail="Case not found")
    return {"case_id": case_id, "audit": case["audit"]}


@app.post("/api/cases/{case_id}/transition")
def transition_case(case_id: str, payload: CaseTransition, user: dict = Depends(get_current_user)):
    allowed = CASE_PERMISSIONS.get(user["role"], set())
    if payload.action not in allowed:
        raise HTTPException(status_code=403, detail=f"Forbidden: role {user['role']} cannot {payload.action}")
    if case_db.get_case(case_id) is None:
        raise HTTPException(status_code=404, detail="Case not found")
    owner = redact_pii(payload.owner or "unassigned")
    notes = redact_pii(payload.notes or "")
    resolution = None
    if payload.action == "close":
        resolution = payload.resolution_code
        if not resolution:
            raise HTTPException(status_code=400, detail="close requires a resolution_code")
        if resolution not in RESOLUTION_CODES:
            raise HTTPException(status_code=400, detail=f"resolution_code must be one of {sorted(RESOLUTION_CODES)}")
    try:
        case = case_db.transition(case_id, payload.action, owner=owner, notes=notes, resolution_code=resolution)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    CASE_TRANSITIONS.labels(payload.action).inc()
    logger.info("Case transition case=%s action=%s status=%s owner=%s",
                case_id, payload.action, case["status"], owner)
    return case


# ------------------------------------------------------------------
# Scenarios A-E replay
# ------------------------------------------------------------------
@app.get("/api/scenarios")
def list_scenarios():
    return {
        "scenarios": ["a", "b", "c", "d", "e"],
        "active": store.active_scenarios,
        "note": "Replay via POST /api/scenarios/{id}/replay. Live demo focus: B and C.",
    }


@app.post("/api/scenarios/{scenario_id}/replay")
def replay_scenario(scenario_id: str, user: dict = Depends(require_role(*SCENARIO_PERMISSION))):
    try:
        res = store.replay_scenario(scenario_id)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=400, detail=str(e))
    if res.get("scenario") == "b":
        _sync_all_possible_cases()
    elif res.get("scenario") == "e" and isinstance(res.get("work_order"), dict):
        wo = res["work_order"]
        case_db.sync_work_order_update(
            case_id=f"CASE-{wo['wo_id']}",
            dma_id=wo.get("dma_id") or "UNMAPPED",
            status=wo.get("status") or "closed",
            owner=wo.get("assignee_role") or "unassigned",
            closed_at=wo.get("closed_at") or iso_z(REFERENCE_NOW),
            resolution_code=wo.get("resolution_code"),
            notes=wo.get("notes") or "Closed via Scenario E",
        )
    SCENARIO_REPLAYS.labels(res["scenario"]).inc()
    logger.info("Scenario replayed: %s", res)
    return {"ok": True, "result": res, "active_scenarios": store.active_scenarios}


@app.post("/api/scenarios/reset")
def reset_baseline(user: dict = Depends(require_role(*SCENARIO_PERMISSION))):
    pipeline.disabled_roles.clear()
    stats = store.load_baseline(scale=store.dataset_scale)
    case_db.reset()
    _sync_all_possible_cases()
    logger.info("Reset to baseline (scale=%s)", store.dataset_scale)
    return {"ok": True, "stats": stats, "dataset_mode": store.dataset_scale}


@app.post("/api/dataset/mode/{mode}")
def switch_dataset_mode(mode: str, user: dict = Depends(require_role(*SCENARIO_PERMISSION))):
    m = mode.lower().strip()
    if m not in ("200k", "50k", "starter"):
        raise HTTPException(status_code=400, detail="mode must be '200k', '50k', or 'starter'")
    pipeline.disabled_roles.clear()
    stats = store.load_baseline(scale=m)
    case_db.reset()
    _sync_all_possible_cases()
    logger.info("Switched dataset mode to %s: %s", m, stats)
    return {"ok": True, "dataset_mode": m, "total_records": _total_records(), "stats": stats}


# ------------------------------------------------------------------
# Ingest hygiene + strict schema validation
# ------------------------------------------------------------------
@app.post("/api/ingest/test-invalid")
def run_invalid_ingest_test(user: dict = Depends(require_role(*INGEST_PERMISSION))):
    result = store.test_invalid_ingest()
    src = "invalid_ingest_test"
    INGEST_ACCEPTED.labels(src).inc(result["accepted"])
    INGEST_REJECTED.labels(src).inc(result["rejected"])
    return result


@app.post("/api/ingest/metrics")
def ingest_metrics(payload: IngestMetricsPayload, user: dict = Depends(require_role(*INGEST_PERMISSION))):
    accepted, rejected = store.validate_and_ingest_metrics(payload.rows, source=payload.source, append=True)
    INGEST_ACCEPTED.labels(payload.source).inc(len(accepted))
    INGEST_REJECTED.labels(payload.source).inc(len(rejected))
    return {"accepted": len(accepted), "rejected": len(rejected), "rejected_details": rejected}


@app.get("/api/ingest/rejected")
def list_rejected_ingest(user: dict = Depends(get_current_user)):
    return {"count": len(store.rejected_ingest_log), "log": store.rejected_ingest_log}


# ------------------------------------------------------------------
# Resilience: fault injection + per-role toggle + fallback ranker
# ------------------------------------------------------------------
@app.get("/api/resilience/roles")
def list_roles(user: dict = Depends(get_current_user)):
    return {"roles": list(ROLE_NAMES), "disabled": sorted(pipeline.disabled_roles), "policy_version": POLICY_VERSION}


@app.post("/api/resilience/toggle-role/{role_name}")
def toggle_role(role_name: str, user: dict = Depends(require_role(*FAULT_PERMISSION))):
    if role_name not in VALID_ROLES:
        raise HTTPException(status_code=400, detail=f"Role must be one of {sorted(VALID_ROLES)}")
    if role_name in pipeline.disabled_roles:
        pipeline.disabled_roles.remove(role_name)
    else:
        pipeline.disabled_roles.add(role_name)
    logger.info("Resilience toggle role=%s disabled=%s", role_name, sorted(pipeline.disabled_roles))
    return {"disabled_roles": sorted(pipeline.disabled_roles), "role": role_name}


@app.post("/api/resilience/fallback-rank")
def force_fallback_rank(user: dict = Depends(require_role(*FAULT_PERMISSION))):
    """Demonstrate deterministic fallback ranker + manual review."""
    FUSION_FALLBACK.inc()
    return {"ok": True, "fallback": True, "queue": pipeline.deterministic_fallback_rank()}


# ------------------------------------------------------------------
# Build-kit naming aliases + extra endpoints (upgrade; existing /health & /api/scenarios/reset still work)
# ------------------------------------------------------------------
@app.get("/healthz")
def healthz():
    return {"status": "ok", "policy_version": POLICY_VERSION}


@app.get("/readyz")
def readyz():
    if not store.dma_master:
        raise HTTPException(status_code=503, detail="Baseline not loaded")
    return {"status": "ready", "dmas": len(store.dma_master), "snapshots": True}


@app.get("/api/version")
def api_version():
    return {"app_version": "1.0.0", "policy_version": POLICY_VERSION,
            "roles": list(ROLE_NAMES), "as_of": iso_z(REFERENCE_NOW)}


@app.get("/api/reports")
def api_reports(
    dma_id: str | None = None,
    q: str | None = None,
    limit: int = 150,
    offset: int = 0,
    user: dict = Depends(get_current_user),
):
    """Evidence-bound report stream. Raw report text is PII-redacted.

    Derives unique/duplicate/ambiguous readings from the same role logic used
    for ranking (`pipeline._dedup_reports`, `pipeline._map_report_to_dma`); no
    invented readings. Ambiguous reports are not assigned to a DMA.
    """
    nlp_summary = pipeline.role_citizen_reports()
    mapped_all = pipeline._reports_mapped_rows
    ambiguous_unassigned = nlp_summary.get("_meta", {}).get("ambiguous_count", 0)

    q_l = (q or "").strip().lower()
    rows = []
    for r, mapped_dma, ambiguous in mapped_all:
        if dma_id is not None and mapped_dma != dma_id:
            continue
        if q_l:
            hay = f"{r.get('report_id','')} {mapped_dma or ''} {r.get('landmark','')} {r.get('text','')} {r.get('channel','')}".lower()
            if q_l not in hay:
                continue
        rows.append((r, mapped_dma, ambiguous))

    rows.sort(key=lambda item: str(item[0].get("ts") or ""), reverse=True)
    if dma_id is not None:
        raw_rows = [item[0] for item in rows]
        unique_total = len(pipeline._dedup_reports(raw_rows)) if raw_rows else 0
        unique_idx = set(pipeline._dedup_reports(raw_rows)) if raw_rows else set()
    else:
        unique_total = sum(v.get("unique_count", 0) for k, v in nlp_summary.items() if k != "_meta")
        unique_idx = set()

    safe_limit = max(1, min(limit, 500))
    safe_offset = max(0, offset)
    page_rows = rows[safe_offset:safe_offset + safe_limit]
    out = []
    for i, (r, mapped_dma, ambiguous) in enumerate(page_rows):
        chan = str(r.get("channel") or "unknown")
        txt = redact_pii(str(r.get("text") or ""))
        dup = bool(r.get("duplicate_of"))
        is_orig = (i + safe_offset in unique_idx) if dma_id is not None else (not dup and not ambiguous)
        reading = ("Duplicate — declared" if dup else
                   "Ambiguous — needs review" if ambiguous else
                   "Original" if is_orig else "Joined by topic")
        out.append({
            "report_id": r.get("report_id"), "ts": r.get("ts"), "channel": chan,
            "text": txt, "reading": reading, "language": r.get("language"),
            "landmark": r.get("landmark"), "dma_id_hint": r.get("dma_id_hint"),
            "mapped_dma_id": mapped_dma, "duplicate_of": r.get("duplicate_of"),
            "lat": r.get("lat"), "lon": r.get("lon"),
        })
    return {
        "dma_id": dma_id,
        "raw": len(rows),
        "unique": unique_total,
        "ambiguous_unassigned": ambiguous_unassigned,
        "limit": safe_limit,
        "offset": safe_offset,
        "reports": out,
    }


@app.get("/api/system")
def api_system(user: dict = Depends(get_current_user)):
    real_metrics = sum(1 for r in store.dma_metrics if not r.get("is_synthetic"))
    synth_metrics = len(store.dma_metrics) - real_metrics
    recent_wos = sorted(store.work_orders.values(), key=lambda x: str(x.get("opened_at") or ""), reverse=True)[:120]
    recent_pes = sorted(store.pressure_events, key=lambda x: str(x.get("ts_start") or ""), reverse=True)[:120]
    return {"status": "ok", "policy_version": POLICY_VERSION, "app_version": "1.0.0",
            "as_of": iso_z(REFERENCE_NOW), "active_scenarios": store.active_scenarios,
            "dataset_mode": store.dataset_scale,
            "total_records": _total_records(),
            "disabled_roles": sorted(pipeline.disabled_roles),
            "sensors": list(store.pressure_feed_status.values()),
            "crews": store.crews,
            "work_orders": recent_wos,
            "pressure_events": recent_pes,
            "landmarks": [
                {"landmark_id": g.get("landmark_id"), "landmark": g.get("landmark"), "dma_id": g.get("dma_id"), "aliases": g.get("aliases")}
                for g in store.gazetteer
            ],
            "dataset_counts": {
                "dmas": len(store.dma_master),
                "real_metrics": real_metrics,
                "synthetic_metrics": synth_metrics,
                "citizen_reports": len(store.citizen_reports),
                "work_orders": len(store.work_orders),
                "pressure_events": len(store.pressure_events),
                "critical_sites": len(store.critical_sites),
                "landmarks": len(store.gazetteer),
                "boundary_polygons": len(store.boundaries.get("features", [])),
                "crews": len(store.crews),
                "total_records": _total_records(),
            },
            "rejects": store.rejected_ingest_log[-50:],
            "case_count": len(case_db.all_cases()),
            "safe_mode": "human-owned; no auto-dispatch; no auto billing/service; suspected loss needs verification"}


_VAL_CACHE: Dict[str, Any] = {}


@app.get("/api/validation/metrics")
def api_validation_metrics(user: dict = Depends(get_current_user)):
    scale_key = store.dataset_scale
    if scale_key not in _VAL_CACHE:
        _VAL_CACHE[scale_key] = evaluate_offline(DATA_PACK_DIR, scale=scale_key if scale_key in ("50k", "200k") else "starter")
    return {"dataset_mode": scale_key, "metrics": _VAL_CACHE[scale_key]}


# ------------------------------------------------------------------
# Live Database & Dataset Table Explorer (/api/db/*)
# ------------------------------------------------------------------
_DB_TABLE_META = [
    ("dma_metrics", "Schema Store", ["dma_id", "ts", "inflow_kl", "metered_consumption_kl", "night_flow_kl_h", "data_quality_flags", "is_synthetic", "source"]),
    ("citizen_reports", "Schema Store", ["report_id", "ts", "channel", "language", "landmark", "dma_id_hint", "duplicate_of", "text"]),
    ("pressure_events", "Schema Store", ["event_id", "dma_id", "ts_start", "severity", "pressure_kpa", "sensor_id", "feed_status"]),
    ("work_orders", "Schema Store", ["wo_id", "dma_id", "opened_at", "type", "status", "priority_hint", "sla_hours_remaining", "assignee_role", "resolution_code"]),
    ("dma_master", "Schema Store", ["dma_id", "name", "zone_code", "centroid_lat", "centroid_lon", "population_est", "pipe_km_est"]),
    ("critical_sites", "Schema Store", ["site_id", "name", "site_type", "dma_id", "lat", "lon"]),
    ("landmark_gazetteer", "Schema Store", ["landmark_id", "landmark", "dma_id", "lat", "lon", "aliases"]),
    ("crews", "Schema Store", ["crew_id", "crew_name", "crew_type", "shift", "status", "base_zone_code", "max_jobs_per_shift"]),
    ("cases", "SQLite (cases)", ["case_id", "dma_id", "status", "owner", "created_at", "updated_at", "audit_count"]),
    ("case_audit", "SQLite (case_audit)", ["case_id", "ts", "action", "status", "owner", "resolution_code", "notes"]),
    ("users", "SQLite (users)", ["username", "role", "created_at"]),
    ("rejected_ingest_log", "Schema Store", ["logged_at", "source", "row_index", "dma_id", "errors"]),
]
_DB_META_MAP = {name: (engine, cols) for name, engine, cols in _DB_TABLE_META}


def _db_format_row(table: str, row: Dict[str, Any]) -> Dict[str, Any]:
    if table == "dma_metrics":
        return {
            "dma_id": row.get("dma_id"),
            "ts": row.get("ts"),
            "inflow_kl": row.get("inflow_kl"),
            "metered_consumption_kl": row.get("metered_consumption_kl"),
            "night_flow_kl_h": row.get("night_flow_kl_h"),
            "data_quality_flags": "|".join(row.get("data_quality_flags") or []),
            "is_synthetic": bool(row.get("is_synthetic")),
            "source": row.get("source"),
        }
    if table == "citizen_reports":
        return {
            "report_id": row.get("report_id"),
            "ts": row.get("ts"),
            "channel": row.get("channel"),
            "language": row.get("language"),
            "landmark": row.get("landmark") or "—",
            "dma_id_hint": row.get("dma_id_hint") or "—",
            "duplicate_of": row.get("duplicate_of") or "—",
            "text": redact_pii(str(row.get("text") or "")),
        }
    if table == "rejected_ingest_log":
        return {
            "logged_at": row.get("logged_at"),
            "source": row.get("source"),
            "row_index": row.get("row_index"),
            "dma_id": row.get("dma_id") or "—",
            "errors": " · ".join(row.get("errors") or []),
        }
    cols = _DB_META_MAP[table][1]
    return {c: row.get(c) for c in cols}


def _db_raw_sequence(table: str, user: dict, dma_id: Optional[str]) -> List[Dict[str, Any]]:
    if table == "dma_metrics":
        if dma_id:
            return list(reversed(store.metrics_by_dma.get(dma_id, [])))
        return store.dma_metrics
    if table == "citizen_reports":
        return store.citizen_reports
    if table == "pressure_events":
        return store.events_by_dma.get(dma_id, []) if dma_id else store.pressure_events
    if table == "work_orders":
        return store.work_orders_by_dma.get(dma_id, []) if dma_id else list(store.work_orders.values())
    if table == "dma_master":
        return [store.dma_master[dma_id]] if (dma_id and dma_id in store.dma_master) else list(store.dma_master.values())
    if table == "critical_sites":
        return store.sites_by_dma.get(dma_id, []) if dma_id else store.critical_sites
    if table == "landmark_gazetteer":
        return store.gazetteer
    if table == "crews":
        return store.crews
    if table == "cases":
        rows = case_db.all_cases()
        return [
            {**c, "audit_count": len(c.get("audit") or [])}
            for c in rows
            if not dma_id or c.get("dma_id") == dma_id
        ]
    if table == "case_audit":
        out = []
        for c in case_db.all_cases():
            if dma_id and c.get("dma_id") != dma_id:
                continue
            for a in c.get("audit") or []:
                out.append({"case_id": c["case_id"], **a})
        out.reverse()
        return out
    if table == "users":
        if user.get("role") != "admin":
            raise HTTPException(status_code=403, detail="Admin role required to inspect users table")
        return _store().list_users()
    if table == "rejected_ingest_log":
        return list(reversed(store.rejected_ingest_log))
    raise HTTPException(status_code=404, detail=f"Unknown table: {table}")


@app.get("/api/db/overview")
def db_overview(user: dict = Depends(get_current_user)):
    cases = case_db.all_cases()
    audit_count = sum(len(c.get("audit") or []) for c in cases)
    users_count = _store().count_users() if user.get("role") == "admin" else None
    counts_map = {
        "dma_metrics": len(store.dma_metrics),
        "citizen_reports": len(store.citizen_reports),
        "pressure_events": len(store.pressure_events),
        "work_orders": len(store.work_orders),
        "dma_master": len(store.dma_master),
        "critical_sites": len(store.critical_sites),
        "landmark_gazetteer": len(store.gazetteer),
        "crews": len(store.crews),
        "cases": len(cases),
        "case_audit": audit_count,
        "users": users_count,
        "rejected_ingest_log": len(store.rejected_ingest_log),
    }
    tables = [
        {
            "name": name,
            "engine": engine,
            "columns": cols,
            "row_count": counts_map.get(name),
            "restricted": (name == "users" and user.get("role") != "admin"),
        }
        for name, engine, cols in _DB_TABLE_META
    ]
    return {
        "dataset_mode": store.dataset_scale,
        "total_records": _total_records(),
        "sqlite_records": len(cases) + audit_count + (users_count or 0),
        "tables": tables,
    }


@app.get("/api/db/table/{table_name}")
def db_table_rows(
    table_name: str,
    dma_id: str | None = None,
    q: str | None = None,
    limit: int = 50,
    offset: int = 0,
    user: dict = Depends(get_current_user),
):
    if table_name not in _DB_META_MAP:
        raise HTTPException(status_code=404, detail=f"Unknown table: {table_name}")
    engine, cols = _DB_META_MAP[table_name]
    dma_filter = (dma_id or "").strip() or None
    q_l = (q or "").strip().lower()
    safe_limit = max(1, min(limit, 200))
    safe_offset = max(0, offset)

    raw_seq = _db_raw_sequence(table_name, user, dma_filter)
    total_rows = len(raw_seq)

    # Fast O(limit) slice when no text/extra filter needed
    if not q_l and not (dma_filter and table_name in ("citizen_reports", "landmark_gazetteer", "rejected_ingest_log")):
        if table_name == "dma_metrics" and not dma_filter:
            # Reverse order without copying 170k list
            end = max(0, total_rows - safe_offset)
            start = max(0, end - safe_limit)
            slice_rows = [raw_seq[i] for i in range(end - 1, start - 1, -1)]
        else:
            slice_rows = raw_seq[safe_offset:safe_offset + safe_limit]
        return {
            "table": table_name,
            "engine": engine,
            "columns": cols,
            "total_rows": total_rows,
            "filtered_rows": total_rows,
            "limit": safe_limit,
            "offset": safe_offset,
            "rows": [_db_format_row(table_name, r) for r in slice_rows],
        }

    # Filtered scan
    matched: List[Dict[str, Any]] = []
    iter_seq = reversed(raw_seq) if (table_name == "dma_metrics" and not dma_filter) else raw_seq
    for r in iter_seq:
        if dma_filter and table_name in ("citizen_reports", "landmark_gazetteer", "rejected_ingest_log"):
            if (r.get("dma_id") or r.get("dma_id_hint")) != dma_filter:
                continue
        fmt = _db_format_row(table_name, r)
        if q_l and not any(q_l in str(v).lower() for v in fmt.values() if v is not None):
            continue
        matched.append(fmt)

    return {
        "table": table_name,
        "engine": engine,
        "columns": cols,
        "total_rows": total_rows,
        "filtered_rows": len(matched),
        "limit": safe_limit,
        "offset": safe_offset,
        "rows": matched[safe_offset:safe_offset + safe_limit],
    }


@app.get("/api/db/table/{table_name}/export")
def db_table_export(
    table_name: str,
    fmt: str = "json",
    dma_id: str | None = None,
    q: str | None = None,
    limit: int = 1000,
    user: dict = Depends(get_current_user),
):
    safe_limit = max(1, min(limit, 5000))
    res = db_table_rows(table_name, dma_id=dma_id, q=q, limit=safe_limit, offset=0, user=user)
    if fmt.lower() == "csv":
        import io, csv as _csv
        buf = io.StringIO()
        w = _csv.writer(buf)
        w.writerow(res["columns"])
        for row in res["rows"]:
            w.writerow([row.get(c, "") for c in res["columns"]])
        return PlainTextResponse(buf.getvalue(), media_type="text/csv")
    return res


@app.get("/api/public/summary")
def api_public_summary():
    """Non-sensitive public overview. No per-DMA detail unless explicitly public."""
    queue = pipeline.run_fusion()
    real_metrics = sum(1 for r in store.dma_metrics if not r.get("is_synthetic"))
    synth_metrics = len(store.dma_metrics) - real_metrics
    sensors = list(store.pressure_feed_status.values())
    live_feeds = sum(1 for s in sensors if s.get("status") == "live")
    stale_feeds = sum(1 for s in sensors if s.get("status") == "stale")
    offline_feeds = sum(1 for s in sensors if s.get("status") == "offline")
    avail_crews = [c for c in store.crews if c.get("status") == "available"]
    out = {
        "as_of": iso_z(REFERENCE_NOW),
        "policy_version": POLICY_VERSION,
        "app_version": "1.0.0",
        "dataset_mode": store.dataset_scale,
        "total_records": _total_records(),
        "dmas_ranked": len(queue),
        "feeds_degraded": sum(1 for i in queue if i.get("degraded_mode")),
        "review_required": sum(1 for i in queue if i.get("review_required")),
        "active_scenarios": store.active_scenarios,
        "public_queue": PUBLIC_QUEUE,
        "fusion_weights": {"temporal_nrw": 0.40, "hydraulic_stress": 0.25, "citizen_reports": 0.20, "impact_constraints": 0.15},
        "dataset_summary": {
            "dmas": len(store.dma_master),
            "real_metrics": real_metrics,
            "synthetic_metrics": synth_metrics,
            "citizen_reports": len(store.citizen_reports),
            "work_orders": len(store.work_orders),
            "pressure_events": len(store.pressure_events),
            "critical_sites": len(store.critical_sites),
            "landmarks": len(store.gazetteer),
            "boundary_polygons": len(store.boundaries.get("features", [])),
        },
        "feed_eta": {
            "total_feeds": len(sensors),
            "live": live_feeds,
            "stale": stale_feeds,
            "offline": offline_feeds,
            "next_daily_cadence_utc": "2025-12-02T00:00:00Z",
            "cadence_hours": 24,
            "max_delay_minutes": max([s.get("delay_minutes") or 0 for s in sensors] or [0]),
        },
        "crew_summary": {
            "crews_total": len(store.crews),
            "crews_available": len(avail_crews),
            "jobs_capacity": sum(int(c.get("max_jobs_per_shift") or 1) for c in avail_crews),
            "active_shift": "16:00Z – 02:00Z (22:00 – 08:00 +06)",
        },
        "note": "Suspected loss only. No wrongdoing finding. No auto-dispatch. A human decides.",
    }
    if PUBLIC_QUEUE:
        out["queue"] = [
            {"rank": i["rank"], "dma_id": i["dma_id"], "dma_name": i["dma_name"],
             "priority_score": i["priority_score"], "confidence": i["confidence"],
             "confidence_band": i["confidence_band"], "next_step": i["next_step"]}
            for i in queue
        ]
    return out


@app.get("/api/audit/export")
def api_audit_export(fmt: str = "json", user: dict = Depends(get_current_user)):
    data = case_db.export_audit()
    if fmt.lower() == "csv":
        import io, csv
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["case_id", "dma_id", "ts", "action", "status", "owner", "notes", "resolution_code"])
        for c in data["cases"]:
            for a in c["audit"]:
                w.writerow([c["case_id"], c["dma_id"], a["ts"], a["action"], a["status"], a["owner"], a.get("notes", ""), a.get("resolution_code") or ""])
        return PlainTextResponse(buf.getvalue(), media_type="text/csv")
    return data


@app.post("/api/reset")
def api_reset_alias(user: dict = Depends(require_role(*SCENARIO_PERMISSION))):
    return reset_baseline()


@app.post("/api/clock")
def api_clock():
    return {"as_of": iso_z(REFERENCE_NOW), "note": "Replay clock = reference now; staleness computed against as_of, never wall-clock."}


# ------------------------------------------------------------------
# Proper authentication + authorization + customization + public pages
# ------------------------------------------------------------------
GOOGLE_MAPS_API_KEY = os.environ.get("GOOGLE_MAPS_API_KEY", "")


@app.get("/api/config")
def api_config():
    """Public, non-sensitive runtime configuration for the browser app."""
    return {
        "app_version": "1.0.0",
        "policy_version": POLICY_VERSION,
        "as_of": iso_z(REFERENCE_NOW),
        "google_maps_enabled": bool(GOOGLE_MAPS_API_KEY),
        "google_maps_key": GOOGLE_MAPS_API_KEY or None,
        "public_queue": PUBLIC_QUEUE,
        "roles": ROLES,
        "resolution_codes": sorted(RESOLUTION_CODES),
        "schematic_map_fallback": not bool(GOOGLE_MAPS_API_KEY),
        "self_registration_role": "admin (first account only), then viewer",
        "elevated_roles_assigned_by": "admin via PUT /api/auth/users/{username}/role",
    }


@app.post("/api/auth/register")
def auth_register(payload: RegisterRequest):
    """Create an account.

    The first account bootstraps the deployment as `admin` so a clean machine
    has a human owner. Every later self-registration is a read-only `viewer`;
    elevated roles are assigned only by an admin through
    `PUT /api/auth/users/{username}/role`. The request's `role` field is
    accepted for compatibility but never trusted.
    """
    role = "admin" if _store().count_users() == 0 else "viewer"
    user = _store().create_user(payload.username, payload.password, role)
    token = create_token(user["username"], user["role"])
    return {"token": token, "token_type": "bearer", "user": user, "bootstrap_admin": role == "admin"}


@app.post("/api/auth/login")
def auth_login(payload: LoginRequest):
    user = _store().authenticate(payload.username, payload.password)
    if not user:
        raise HTTPException(status_code=401, detail="Invalid username or password")
    token = create_token(user["username"], user["role"])
    return {"token": token, "token_type": "bearer", "user": user}


@app.get("/api/auth/me")
def auth_me(user: dict = Depends(get_current_user)):
    return {"user": user, "prefs": _store().get_prefs(user["username"])}


@app.get("/api/auth/users")
def auth_users(user: dict = Depends(require_role(*ADMIN_PERMISSION))):
    return {"users": _store().list_users()}


@app.put("/api/auth/users/{username}/role")
def auth_set_role(username: str, role: str, user: dict = Depends(require_role(*ADMIN_PERMISSION))):
    if role not in ROLES:
        raise HTTPException(status_code=400, detail=f"role must be one of {ROLES}")
    target = _store().get_user(username)
    if target is None:
        raise HTTPException(status_code=404, detail="user not found")
    if target["role"] == "admin" and role != "admin":
        admins = [u for u in _store().list_users() if u["role"] == "admin"]
        if len(admins) <= 1:
            raise HTTPException(status_code=400, detail="cannot demote the last admin")
    with _store()._conn() as c:
        c.execute("UPDATE users SET role=? WHERE username=?", (role, username))
    return {"user": _store().get_user(username), "changed_by": user["username"]}


@app.get("/api/prefs")
def get_prefs(user: dict = Depends(get_current_user)):
    return {"prefs": _store().get_prefs(user["username"])}


@app.put("/api/prefs")
def put_prefs(payload: PrefsRequest, user: dict = Depends(get_current_user)):
    allowed = {"lang", "theme", "density", "map", "view"}
    clean = {k: v for k, v in (payload.prefs or {}).items() if k in allowed}
    return {"prefs": _store().set_prefs(user["username"], clean)}


PUBLIC_HTML = {
    "login": "Login",
    "register": "Register",
    "public": "Public overview",
    "about": "About",
    "privacy": "Privacy",
    "customize": "Customization",
}

_PUBLIC_SHELL = """<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__ · AquaWatch</title>
<style>
:root{--bg:#f3f5f4;--surface:#fff;--surface2:#f7f8f8;--ink:#111827;--muted:#5f6b76;--line:#dde3e1;--line2:#c8d0cd;--ok:#1b7f3a;--warn:#b45309;--risk:#b91c1c}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.55 system-ui,-apple-system,Segoe UI,Roboto,Arial,sans-serif}
a{color:inherit}header{background:var(--surface);border-bottom:1px solid var(--line)}
.wrap{max-width:1040px;margin:0 auto;padding:0 18px}
.top{display:flex;gap:16px;align-items:center;justify-content:space-between;min-height:62px;flex-wrap:wrap}
.brand{display:flex;gap:10px;align-items:center;font-weight:700;font-size:20px;letter-spacing:-.02em;text-decoration:none}
.mark{width:30px;height:30px;border:1px solid var(--line2);border-radius:8px;display:grid;place-items:center;background:var(--surface2);font-size:15px}
nav{display:flex;gap:4px;flex-wrap:wrap}nav a{text-decoration:none;color:var(--muted);padding:7px 10px;border-radius:7px;font-size:13px}
nav a:hover{background:var(--surface2);color:var(--ink)}nav a.on{background:var(--surface2);color:var(--ink);font-weight:650}
main{padding:34px 0 56px}h1{font-size:34px;line-height:1.1;letter-spacing:-.03em;margin:0 0 10px}h2{font-size:18px;margin:28px 0 10px}
.lead{font-size:16px;color:var(--muted);max-width:720px}.card{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:18px}
.grid{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:22px 0}@media(max-width:820px){.grid{grid-template-columns:repeat(2,1fr)}}@media(max-width:520px){.grid{grid-template-columns:1fr}}
.stat .k{font-size:11px;color:var(--muted);text-transform:uppercase;letter-spacing:.05em}.stat .v{font-size:30px;font-weight:650;margin-top:6px;font-variant-numeric:tabular-nums}
.two{display:grid;grid-template-columns:1fr 1fr;gap:14px}@media(max-width:760px){.two{grid-template-columns:1fr}}
form{display:grid;gap:10px;max-width:430px}label{display:grid;gap:5px;font-size:12px;color:var(--muted)}
input,select{width:100%;padding:9px 11px;border:1px solid var(--line2);border-radius:8px;background:var(--surface);color:var(--ink);font:inherit;min-height:38px}
button{cursor:pointer;font:inherit;padding:9px 13px;border-radius:8px;border:1px solid var(--line2);background:var(--surface);color:var(--ink);min-height:38px}
button.primary{background:var(--ink);color:var(--bg);border-color:var(--ink)}button:disabled{opacity:.55;cursor:not-allowed}
.msg{border:1px solid var(--line);border-radius:8px;padding:10px 12px;background:var(--surface2);color:var(--muted);font-size:13px}
.msg.err{color:var(--risk);border-color:#f0c4c4;background:#fdf1f1}.msg.ok{color:var(--ok);border-color:#bfe3ca;background:#eef8f1}
ul{padding-left:20px;margin:8px 0}li{margin:5px 0}.muted{color:var(--muted)}.small{font-size:12px}
.tag{display:inline-flex;align-items:center;gap:6px;border:1px solid var(--line);border-radius:999px;padding:3px 9px;background:var(--surface2);font-size:12px;color:var(--muted)}
.pill-ok{color:var(--ok);background:#e8f5ec;border-color:transparent}.pill-warn{color:var(--warn);background:#fff3d6;border-color:transparent}
table{width:100%;border-collapse:collapse}th,td{text-align:left;padding:9px 8px;border-bottom:1px solid var(--line);font-size:13px}th{font-size:11px;text-transform:uppercase;letter-spacing:.04em;color:var(--muted)}
code{background:var(--surface2);border:1px solid var(--line);border-radius:5px;padding:1px 5px;font-size:12px}
footer{border-top:1px solid var(--line);color:var(--muted);font-size:12px;padding:18px 0;margin-top:40px}
.lang-switch{display:inline-flex;border:1px solid var(--line2);border-radius:8px;overflow:hidden;margin-left:8px}
.lang-switch button{border:none;border-radius:0;min-height:28px;padding:3px 9px;background:transparent;font-size:12px}
.lang-switch button.on{background:var(--ink);color:var(--bg)}
</style></head><body>
<header><div class="wrap top">
<a class="brand" href="/public"><span class="mark">◉</span>AquaWatch</a>
<nav>
<a href="/public" class="__PUBLIC__" data-en="Overview" data-bn="সংক্ষিপ্ত বিবরণ">Overview</a>
<a href="/infra" class="__INFRA__" data-en="Infra & AI" data-bn="ইনফ্রা ও এআই">Infra &amp; AI</a>
<a href="/about" class="__ABOUT__" data-en="About" data-bn="সম্পর্কে">About</a>
<a href="/privacy" class="__PRIVACY__" data-en="Privacy" data-bn="গোপনীয়তা">Privacy</a>
<a href="/customize" class="__CUSTOMIZE__" data-en="Customize" data-bn="কাস্টমাইজ">Customize</a>
<a href="/login" class="__LOGIN__" data-en="Login" data-bn="লগইন">Login</a>
<a href="/register" class="__REGISTER__" data-en="Register" data-bn="নিবন্ধন">Register</a>
<a href="/" data-en="Operator →" data-bn="অপারেটর →">Operator →</a>
<span class="lang-switch" aria-label="Language"><button type="button" id="pub-lang-en" onclick="setPubLang('en')">EN</button><button type="button" id="pub-lang-bn" onclick="setPubLang('bn')">বাংলা</button></span>
</nav></div></header>
<main><div class="wrap">__BODY__</div></main>
<footer><div class="wrap"><span data-en="AquaWatch · Dhaka Water Loss Operations" data-bn="AquaWatch · ঢাকা ওয়াটার লস অপারেশনস">AquaWatch · Dhaka Water Loss Operations</span> · <a href="https://aquawatch.luzayer.xyz" target="_blank" rel="noopener noreferrer">aquawatch.luzayer.xyz</a> · <a href="/healthz">/healthz</a> · <a href="/api/version">/api/version</a></div></footer>
<script>
function getPubLang(){try{return JSON.parse(localStorage.getItem('aq_prefs')||'{}').lang||'en'}catch{return 'en'}}
function applyPubLang(){
  var l=getPubLang();
  document.documentElement.lang=l;
  var enB=document.getElementById('pub-lang-en'), bnB=document.getElementById('pub-lang-bn');
  if(enB) enB.className=l==='en'?'on':'';
  if(bnB) bnB.className=l==='bn'?'on':'';
  document.querySelectorAll('[data-en]').forEach(function(el){el.textContent=l==='bn'?el.getAttribute('data-bn'):el.getAttribute('data-en');});
}
function setPubLang(l){
  try{var p=JSON.parse(localStorage.getItem('aq_prefs')||'{}');p.lang=l;localStorage.setItem('aq_prefs',JSON.stringify(p));}catch{}
  applyPubLang();
}
applyPubLang();
</script>
</body></html>"""


def _public_page(title: str, body: str, active: str = "") -> HTMLResponse:
    html = (_PUBLIC_SHELL
            .replace("__TITLE__", title)
            .replace("__BODY__", body))
    for key in ("public", "infra", "about", "privacy", "customize", "login", "register"):
        html = html.replace(f"__{key.upper()}__", "on" if key == active else "")
    return HTMLResponse(html)


_LOGIN_JS = """<script>
const f=document.getElementById('auth');const msg=document.getElementById('msg');
f.addEventListener('submit',async e=>{e.preventDefault();msg.className='msg';msg.textContent='Signing in…';
try{
const endpoint=location.pathname==='/register'?'/api/auth/register':'/api/auth/login';
const r=await fetch(endpoint,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({username:f.username.value,password:f.password.value})});
const j=await r.json();if(!r.ok){const d=j.detail;throw new Error(Array.isArray(d)?d.map(x=>x.msg||String(x)).join(', '):(d||'Request failed'));}
localStorage.setItem('aq_token',j.token);msg.className='msg ok';msg.textContent='Signed in as '+j.user.username+' ('+j.user.role+'). Opening operator console…';setTimeout(()=>location.href='/',650);
}catch(err){msg.className='msg err';msg.textContent=err.message;}});
</script>"""


@app.get("/login", response_class=HTMLResponse)
def page_login():
    body = """<div class="two"><div>
<h1>Operator login</h1><p class="lead">Sign in to inspect the prioritized DMA queue, telemetry evidence, and active cases.</p>
<form id="auth"><label>Username<input name="username" autocomplete="username" required></label>
<label>Password<input name="password" type="password" autocomplete="current-password" required></label>
<button class="primary" type="submit">Login</button><div id="msg" class="msg">JWT bearer token · bcrypt-hashed password · role-based authorization.</div></form>
<p class="small muted">No account? <a href="/register">Register</a>. First account bootstraps as admin; later self-registration is viewer-only.</p>
</div><div class="card"><h2 style="margin-top:0">Public pages</h2><p class="muted">Read the overview, responsible-design notes, and privacy statement without signing in.</p>
<p><a class="tag" href="/public">Overview</a> <a class="tag" href="/about">About</a> <a class="tag" href="/privacy">Privacy</a></p>
<h2>What you can do by role</h2><ul class="small muted"><li><b>Admin</b> — all actions + user roles.</li><li><b>Coordinator</b> — replay scenarios, assign/acknowledge/escalate/close cases.</li><li><b>Crew lead</b> — acknowledge/escalate/close cases.</li><li><b>Analyst</b> — read evidence, notes, export audit.</li><li><b>Viewer</b> — read-only queue and evidence.</li></ul></div></div>"""
    return _public_page("Login", body + _LOGIN_JS, "login")


@app.get("/register", response_class=HTMLResponse)
def page_register():
    body = """<div class="two"><div>
<h1>Create an account</h1><p class="lead">Self-registration creates a read-only viewer. The first account on a clean deployment bootstraps as <b>admin</b> so a human owner exists. Elevated roles are assigned by an admin — never self-selected.</p>
<form id="auth"><label>Username<input name="username" autocomplete="username" minlength="3" required></label>
<label>Password<input name="password" type="password" autocomplete="new-password" minlength="8" required></label>
<button class="primary" type="submit">Register</button><div id="msg" class="msg">Passwords are bcrypt-hashed. No admin self-registration.</div></form>
<p class="small muted">Already registered? <a href="/login">Login</a>.</p>
</div><div class="card"><h2 style="margin-top:0">Why roles are assigned</h2><p class="muted">Case assignment, escalation, and closure change real field decisions. Those actions require an accountable human role. Read-only access stays open to new accounts.</p>
<p class="small muted">Admins manage roles at <code>PUT /api/auth/users/{username}/role</code> from the System page.</p></div></div>"""
    return _public_page("Register", body + _LOGIN_JS, "register")


@app.get("/public", response_class=HTMLResponse)
def page_public():
    body = """<div style="display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap">
<div>
<h1 data-en="Dhaka DMA Water Loss Overview" data-bn="ঢাকা ডিএমএ পানির ক্ষতি ওভারভিউ">Dhaka DMA Water Loss Overview</h1>
<p class="lead" data-en="Live district metered area telemetry, citizen report clustering, and crew investigation status." data-bn="লাইভ ডিএমএ টেলিমেট্রি, নাগরিক অভিযোগ ক্লাস্টারিং এবং ক্রু তদন্তের অবস্থা।">Live district metered area telemetry, citizen report clustering, and crew investigation status.</p>
</div>
<div><a href="/login"><button class="primary" data-en="Open Operator Console →" data-bn="অপারেটর কনসোল খুলুন →">Open Operator Console →</button></a></div>
</div>

<div class="grid">
<div class="card stat"><div class="k">DMAs monitored</div><div class="v" id="s-dmas">—</div><div class="small muted">active zones</div></div>
<div class="card stat"><div class="k">Pressure feeds</div><div class="v" id="s-deg">—</div><div class="small muted">telemetry status</div></div>
<div class="card stat"><div class="k">Review required</div><div class="v" id="s-rev">—</div><div class="small muted">open checks</div></div>
<div class="card stat"><div class="k">Latest clock (as_of)</div><div class="v" id="s-asof" style="font-size:15px">—</div><div class="small muted" id="s-next">Next update: —</div></div>
</div>

<div class="card" style="margin-bottom:14px">
<h2 style="margin-top:0" data-en="Signal Fusion Pipeline" data-bn="সিগন্যাল ফিউশন পাইপলাইন">Signal Fusion Pipeline</h2>
<svg viewBox="0 0 1040 226" width="100%" style="display:block;max-width:100%" role="img" aria-label="Signal Fusion architecture diagram">
  <rect x="10" y="12" width="210" height="40" rx="8" fill="#f7f8f8" stroke="#c8d0cd"/><text x="24" y="36" font-size="12" font-weight="600" fill="#111827">01 Temporal / NRW (×0.40)</text>
  <rect x="10" y="64" width="210" height="40" rx="8" fill="#f7f8f8" stroke="#c8d0cd"/><text x="24" y="88" font-size="12" font-weight="600" fill="#111827">02 Hydraulic Stress (×0.25)</text>
  <rect x="10" y="116" width="210" height="40" rx="8" fill="#f7f8f8" stroke="#c8d0cd"/><text x="24" y="140" font-size="12" font-weight="600" fill="#111827">03 Citizen Reports (×0.20)</text>
  <rect x="10" y="168" width="210" height="40" rx="8" fill="#f7f8f8" stroke="#c8d0cd"/><text x="24" y="192" font-size="12" font-weight="600" fill="#111827">04 Impact &amp; SLA (×0.15)</text>
  <path d="M220 32 L262 96 M220 84 L262 104 M220 136 L262 114 M220 188 L262 122" stroke="#5f6b76" stroke-width="1.6" fill="none"/>
  <rect x="262" y="56" width="252" height="106" rx="10" fill="#eff6ff" stroke="#1d4ed8" stroke-width="1.6"/>
  <text x="278" y="84" font-size="13.5" font-weight="700" fill="#1d4ed8">Signal Fusion Engine</text>
  <text x="278" y="103" font-size="11" fill="#111827">Multi-signal ranking</text>
  <text x="278" y="122" font-size="10.5" fill="#5f6b76">Weighted role scoring</text>
  <text x="278" y="141" font-size="10.5" fill="#5f6b76">Artifact &amp; surge separation</text>
  <path d="M514 109 L546 109" stroke="#5f6b76" stroke-width="1.8"/>
  <rect x="546" y="56" width="234" height="106" rx="10" fill="#fff3d6" stroke="#b45309" stroke-width="1.5"/>
  <text x="562" y="84" font-size="13.5" font-weight="700" fill="#b45309">Data Guardrails</text>
  <text x="562" y="103" font-size="11" fill="#111827">Stale / offline confidence cap</text>
  <text x="562" y="122" font-size="10.5" fill="#5f6b76">Verify-first on report flood</text>
  <text x="562" y="141" font-size="10.5" fill="#5f6b76">Deterministic fallback ranker</text>
  <path d="M780 109 L812 109" stroke="#5f6b76" stroke-width="1.8"/>
  <rect x="812" y="56" width="218" height="106" rx="10" fill="#e8f5ec" stroke="#15803d" stroke-width="1.5"/>
  <text x="828" y="84" font-size="13.5" font-weight="700" fill="#15803d">Operator Decision</text>
  <text x="828" y="103" font-size="11" fill="#111827">Assign → Ack → Close</text>
  <text x="828" y="122" font-size="10.5" fill="#5f6b76">Append-only audit log</text>
  <text x="828" y="141" font-size="10.5" fill="#5f6b76">Accountable field workflow</text>
</svg>
</div>

<div class="two">
<div class="card"><h2 style="margin-top:0">Data ETA &amp; Telemetry Cadence</h2>
<ul class="muted small" id="eta-list">
<li>Loading live feed cadence…</li>
</ul></div>
<div class="card"><h2 style="margin-top:0">Live Dataset &amp; Crew Window</h2>
<ul class="muted small" id="ops-list">
<li>Loading dataset &amp; crew metrics…</li>
</ul></div>
</div>

<script>
fetch('/api/public/summary').then(r=>r.json()).then(s=>{
  document.getElementById('s-dmas').textContent=s.dmas_ranked;
  const f=s.feed_eta||{};
  document.getElementById('s-deg').textContent=(f.live??'—')+' live / '+s.feeds_degraded+' deg';
  document.getElementById('s-rev').textContent=s.review_required;
  document.getElementById('s-asof').textContent=s.as_of;
  document.getElementById('s-next').textContent='Next daily ETA: '+(f.next_daily_cadence_utc||'—');
  const ds=s.dataset_summary||{}; const cs=s.crew_summary||{};
  document.getElementById('eta-list').innerHTML=
    '<li><b>Telemetry cadence:</b> Daily 24h UTC rollover (next '+ (f.next_daily_cadence_utc||'—') +')</li>'+
    '<li><b>Pressure feeds:</b> '+ (f.live||0) +' live, '+ (f.stale||0) +' stale, '+ (f.offline||0) +' offline (max delay '+ (f.max_delay_minutes||0) +' min)</li>'+
    '<li><b>Active shift:</b> '+ (cs.active_shift||'—') +'</li>';
  document.getElementById('ops-list').innerHTML=
    '<li><b>Metrics:</b> '+ (ds.real_metrics||0) +' observed rows · '+ (ds.synthetic_metrics||0) +' 28d baseline rows</li>'+
    '<li><b>Records:</b> '+ (ds.citizen_reports||0) +' citizen reports · '+ (ds.work_orders||0) +' work orders · '+ (ds.pressure_events||0) +' pressure events</li>'+
    '<li><b>Crew capacity:</b> '+ (cs.crews_available||0) +'/'+ (cs.crews_total||0) +' available ('+ (cs.jobs_capacity||0) +' jobs capacity)</li>';
}).catch(()=>{document.getElementById('eta-list').innerHTML='<li>Summary unavailable.</li>';});
</script>"""
    return _public_page("Public overview", body, "public")


@app.get("/about", response_class=HTMLResponse)
def page_about():
    body = """<h1>About AquaWatch</h1><p class="lead">A decision-support platform for a city water utility control room. It ranks what to investigate first, with evidence, while data is late, missing, or contradictory.</p>
<h2>Product in one sentence</h2><div class="card">Help a coordinator choose the next crew safely, with evidence, while the system is still running.</div>
<h2>Intelligence</h2><div class="grid"><div class="card"><b>Temporal / NRW</b><p class="small muted">Night-flow uplift vs baseline, apparent loss, data-quality flags.</p></div><div class="card"><b>Hydraulic stress</b><p class="small muted">Pressure events, feed staleness, open work orders, SLA context.</p></div><div class="card"><b>Citizen reports</b><p class="small muted">Language-aware dedup, landmark mapping, viral discount.</p></div><div class="card"><b>Impact / constraints</b><p class="small muted">Critical sites, population proxy, crew constraints.</p></div></div>
<p class="muted">Policy Fusion combines role verdicts with visible weights. If a role fails, the platform fuses the remaining roles, surfaces the gap, and can fall back to a deterministic ranker with manual review on every item.</p>
<h2>Scenario replay</h2><p class="muted">A–E cover billing artifacts, report floods, stale pressure, conflicting signals, and partial holdout data. B and C are the live demo focus. Staleness is computed against the replay clock, never wall-clock.</p>
<h2>Responsible design</h2><ul class="muted"><li>Suspected loss, needs verification, unusual pattern.</li><li>No wrongdoing verdicts; no automatic dispatch; no billing/service/valve control.</li><li>Ground-truth labels are quarantined and never feed production ranking.</li><li>The case audit is append-only and human-owned.</li></ul>
<p><a class="tag" href="/public">Public overview</a> <a class="tag" href="/privacy">Privacy</a> <a class="tag" href="/login">Operator login</a></p>"""
    return _public_page("About", body, "about")


@app.get("/privacy", response_class=HTMLResponse)
def page_privacy():
    body = """<h1>Privacy & security</h1><p class="lead">Synthetic IDs only. No real customer data is required to run this demonstration.</p>
<div class="two"><div class="card"><h2 style="margin-top:0">Data handling</h2><ul class="muted"><li>Raw observations are immutable; overlays and flags are separate records.</li><li>Report text is PII-redacted before it reaches logs or the evidence API.</li><li>Invalid ingest is rejected and logged with a reason — never silently dropped.</li><li>Ground-truth labels are used only by offline validation, never by ranking.</li></ul></div>
<div class="card"><h2 style="margin-top:0">Authentication</h2><ul class="muted"><li>JWT bearer tokens with a configurable TTL.</li><li>Passwords are bcrypt-hashed; no plaintext storage.</li><li>Role-based authorization on case, scenario, ingest, and fault actions.</li><li>No secrets in the repository. Configure via environment variables.</li></ul></div></div>
<h2>Deployment notes</h2><p class="muted">Set <code>AQUAPULSE_SECRET_KEY</code>, <code>AQUAPULSE_ADMIN_USER</code>, and <code>AQUAPULSE_ADMIN_PASSWORD</code> in production. Google Maps is optional; without a key the UI uses an offline schematic. Public queue access is off by default.</p>
<p><a class="tag" href="/public">Public overview</a> <a class="tag" href="/about">About</a></p>"""
    return _public_page("Privacy", body, "privacy")


@app.get("/customize", response_class=HTMLResponse)
def page_customize():
    body = """<h1>Customize</h1><p class="lead">Per-user preferences are stored in SQLite and applied to the operator console: language, theme, density, and default map mode.</p>
<div class="two"><div class="card"><h2 style="margin-top:0">Options</h2><ul class="muted"><li><b>Language</b> — English-first with Bangla alert text; UI labels can switch to বাংলা.</li><li><b>Theme</b> — light or dark, no gradients.</li><li><b>Density</b> — comfortable or compact rows.</li><li><b>Default map</b> — schematic SVG, 3D score view, or Google Maps when configured.</li></ul><p class="small muted">Sign in and open <b>System → Customization</b> to save changes for your account. `GET/PUT /api/prefs` is the API.</p></div>
<div class="card"><h2 style="margin-top:0">Design constraints</h2><ul class="muted"><li>No gradient or decorative color; status is always icon + text.</li><li>Tabular numerals for scores and timestamps.</li><li>Keyboard shortcuts 1–5 switch Queue, Map, Cases, Reports, System.</li><li>Bangla alert text appears wherever an alert is shown.</li></ul><p><a class="tag" href="/login">Sign in to customize</a></p></div></div>"""
    return _public_page("Customization", body, "customize")


@app.get("/infra", response_class=HTMLResponse)
def page_infra():
    body = """<div style="display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap">
<div>
<h1 data-en="Infrastructure, Models & NLP Pipeline" data-bn="অবকাঠামো, মডেল ও এনএলপি পাইপলাইন">Infrastructure, Models &amp; NLP Pipeline</h1>
<p class="lead" data-en="CPU-only multi-signal architecture combining temporal CUSUM anomaly detection, hydraulic stress, multilingual TF-IDF + gazetteer NLP, and multi-criteria impact ranking." data-bn="সিপিইউ-ভিত্তিক মাল্টি-সিগন্যাল আর্কিটেকচার: টেম্পোরাল CUSUM, হাইড্রোলিক চাপ, বহুভাষিক TF-IDF + গেজেটিয়ার NLP এবং প্রভাব র‍্যাঙ্কিং।">CPU-only multi-signal architecture combining temporal CUSUM anomaly detection, hydraulic stress, multilingual TF-IDF + gazetteer NLP, and multi-criteria impact ranking.</p>
</div>
<div><a href="https://aquawatch.luzayer.xyz" target="_blank" rel="noopener noreferrer"><button type="button">aquawatch.luzayer.xyz ↗</button></a> <a href="/login"><button class="primary">Open Operator Console →</button></a></div>
</div>

<div class="grid">
<div class="card stat"><div class="k">Compute Runtime</div><div class="v" style="font-size:16px">CPU Only</div><div class="small muted">Python 3.11 · FastAPI · Docker</div></div>
<div class="card stat"><div class="k">Intelligence Roles</div><div class="v" style="font-size:16px">4 Roles + Fusion</div><div class="small muted">weights 0.40 / 0.25 / 0.20 / 0.15</div></div>
<div class="card stat"><div class="k">Loaded Records</div><div class="v" id="i-records">—</div><div class="small muted" id="i-mode">dataset scale</div></div>
<div class="card stat"><div class="k">DMAs / Observability</div><div class="v" id="i-dmas">—</div><div class="small muted">/healthz · /readyz · /metrics</div></div>
</div>

<div class="card" style="margin-bottom:14px">
<h2 style="margin-top:0">System Architecture (Ingest → Roles → Fusion → Storage → Observability)</h2>
<svg viewBox="0 0 1040 245" width="100%" style="display:block;max-width:100%" role="img" aria-label="AquaWatch end-to-end infrastructure diagram">
  <rect x="10" y="16" width="195" height="210" rx="10" fill="#f7f8f8" stroke="#c8d0cd"/>
  <text x="24" y="40" font-size="12.5" font-weight="700" fill="#111827">1. Schema Ingest</text>
  <text x="24" y="64" font-size="11" fill="#5f6b76">Data_Pack + scale_200k</text>
  <text x="24" y="84" font-size="11" fill="#5f6b76">Strict JSON-schema checks</text>
  <text x="24" y="104" font-size="11" fill="#5f6b76">Invalid row reject + log</text>
  <text x="24" y="124" font-size="11" fill="#5f6b76">Regex PII redaction</text>
  <text x="24" y="144" font-size="11" fill="#5f6b76">ground_truth_tag quarantine</text>
  <text x="24" y="164" font-size="11" fill="#5f6b76">Per-DMA dict indexes</text>
  <path d="M205 120 L236 120" stroke="#5f6b76" stroke-width="1.8"/>

  <rect x="236" y="16" width="235" height="210" rx="10" fill="#eff6ff" stroke="#1d4ed8"/>
  <text x="250" y="40" font-size="12.5" font-weight="700" fill="#1d4ed8">2. 4 CPU Models</text>
  <text x="250" y="66" font-size="11" fill="#111827">Temporal / NRW (0.40)</text>
  <text x="250" y="83" font-size="10.5" fill="#5f6b76">Median baseline + 5-step CUSUM</text>
  <text x="250" y="108" font-size="11" fill="#111827">Hydraulic Stress (0.25)</text>
  <text x="250" y="125" font-size="10.5" fill="#5f6b76">Pressure severity + WO SLA age</text>
  <text x="250" y="150" font-size="11" fill="#111827">Citizen Report NLP (0.20)</text>
  <text x="250" y="167" font-size="10.5" fill="#5f6b76">TF-IDF (1,2) + cosine &gt;= 0.65</text>
  <text x="250" y="192" font-size="11" fill="#111827">Impact Constraints (0.15)</text>
  <text x="250" y="209" font-size="10.5" fill="#5f6b76">Critical sites + crew shift limits</text>
  <path d="M471 120 L502 120" stroke="#5f6b76" stroke-width="1.8"/>

  <rect x="502" y="16" width="248" height="210" rx="10" fill="#fff3d6" stroke="#b45309"/>
  <text x="516" y="40" font-size="12.5" font-weight="700" fill="#b45309">3. Fusion &amp; Guardrails</text>
  <text x="516" y="66" font-size="11" fill="#111827">F1 Billing Artifact Suppression</text>
  <text x="516" y="84" font-size="10.5" fill="#5f6b76">Negative apparent loss -&gt; cap 0.25</text>
  <text x="516" y="108" font-size="11" fill="#111827">F2 Verification-First Conflict</text>
  <text x="516" y="126" font-size="10.5" fill="#5f6b76">Report flood + flat NF -&gt; conf 0.48</text>
  <text x="516" y="150" font-size="11" fill="#111827">F3 Per-DMA Degraded Mode</text>
  <text x="516" y="168" font-size="10.5" fill="#5f6b76">Stale 0.45 / Offline 0.30 conf cap</text>
  <text x="516" y="192" font-size="11" fill="#111827">F4 Deterministic Fallback</text>
  <text x="516" y="210" font-size="10.5" fill="#5f6b76">Heuristic ranker when role/fusion fails</text>
  <path d="M750 120 L781 120" stroke="#5f6b76" stroke-width="1.8"/>

  <rect x="781" y="16" width="248" height="210" rx="10" fill="#e8f5ec" stroke="#15803d"/>
  <text x="795" y="40" font-size="12.5" font-weight="700" fill="#15803d">4. Storage, UI &amp; Metrics</text>
  <text x="795" y="66" font-size="11" fill="#111827">SQLite Case &amp; Audit DB</text>
  <text x="795" y="84" font-size="10.5" fill="#5f6b76">Bulk case sync + append-only log</text>
  <text x="795" y="108" font-size="11" fill="#111827">SQLite Auth (bcrypt + JWT)</text>
  <text x="795" y="126" font-size="10.5" fill="#5f6b76">5 RBAC roles + per-user prefs</text>
  <text x="795" y="150" font-size="11" fill="#111827">FastAPI + GZip + JSON Cache</text>
  <text x="795" y="168" font-size="10.5" fill="#5f6b76">React SPA + Google Maps + GeoJSON</text>
  <text x="795" y="192" font-size="11" fill="#111827">Prometheus /metrics &amp; /healthz</text>
  <text x="795" y="210" font-size="10.5" fill="#5f6b76">Bilingual EN / Bangla alerts</text>
</svg>
</div>

<div class="two">
<div class="card"><h2 style="margin-top:0">Statistical &amp; ML Models</h2><ul class="small muted">
<li><b>Temporal / NRW (0.40):</b> Per-DMA median baseline (<code>np.median</code> excluding <code>billing_batch</code>), night-flow &amp; inflow % delta, 5-step one-sided CUSUM detector, and negative apparent-loss artifact detection.</li>
<li><b>Hydraulic Stress (0.25):</b> Severity-weighted pressure events (<code>low=0.12</code>, <code>medium=0.20</code>, <code>high=0.28</code>), open work-order age &amp; SLA decay, and replay-clock staleness.</li>
<li><b>Impact &amp; Constraints (0.15):</b> Multi-criteria score combining nearby clinics/schools/hospitals, SLA-urgent open work orders (&lt;24h), and active shift crew availability.</li>
</ul></div>
<div class="card"><h2 style="margin-top:0">NLP Pipeline (EN / Bangla / Banglish)</h2><ul class="small muted">
<li><b>TF-IDF + Cosine Dedup:</b> <code>scikit-learn TfidfVectorizer(ngram_range=(1,2), min_df=1)</code> + pairwise cosine similarity <code>&gt;= 0.65</code> + explicit <code>duplicate_of</code> collapsing.</li>
<li><b>Gazetteer Landmark Resolution:</b> Substring matching against pipe-separated EN/BN/Banglish aliases in <code>landmark_gazetteer</code>; ambiguous/unmatched reports route to triage instead of guessing.</li>
<li><b>Anti-Viral Cap &amp; Bilingual Alerts:</b> Citizen score capped at <code>0.85</code>; template-bound Bangla explanation reads strictly from stored telemetry fields; regex redacts PII before logs/APIs.</li>
</ul></div>
</div>
<script>
fetch('/api/public/summary').then(r=>r.json()).then(s=>{
  document.getElementById('i-records').textContent=(s.total_records||0).toLocaleString();
  document.getElementById('i-mode').textContent='mode: '+(s.dataset_mode||'—').toUpperCase();
  document.getElementById('i-dmas').textContent=(s.dmas_ranked||0)+' DMAs';
}).catch(()=>{});
</script>"""
    return _public_page("Infrastructure & AI", body, "infra")
