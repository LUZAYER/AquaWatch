"""
AquaPulse Command — data models.

Two layers:
  1. Pydantic schemas for API + ingest validation (typed, strict).
  2. SQLAlchemy ORM + SQLite `CaseDatabase` for the human-owned case audit
     workflow (assign -> act -> resolve/escalate with append-only audit).

Schema source of truth: data/Data_Pack/schemas/*.json. We match those JSON
Schemas and document any extension (e.g. is_synthetic, audit history).
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field, field_validator
from sqlalchemy import Column, DateTime, ForeignKey, Integer, String, Text, create_engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

# ---------------------------------------------------------------------------
# Constants matching data/Data_Pack/schemas/*.json
# ---------------------------------------------------------------------------

DMA_ID_PATTERN = r"^DMA-[A-Z]{3}-[0-9]{3}$"
ALLOWED_METRIC_FLAGS = {"ok", "estimated", "stale", "interpolated", "billing_batch"}
WORK_ORDER_TYPES = {"suspected_leak", "meter_audit", "pressure_survey", "illegal_connection_review"}
WORK_ORDER_STATUSES = {"open", "assigned", "in_progress", "closed", "escalated"}
CREW_TYPES = {"acoustic_survey", "excavation_repair", "pressure_survey", "meter_audit"}
CREW_STATUSES = {"available", "busy", "off_shift"}
FEED_STATUSES = {"live", "stale", "offline"}
REPORT_CHANNELS = {"app", "call_center", "social", "ward_booth"}
REPORT_LANGUAGES = {"bn", "en", "mixed"}
SITE_TYPES = {"school", "clinic", "hospital", "other"}

# Case workflow (human-owned). distinct from work-order statuses.
CASE_ACTIONS = {"assign", "acknowledge", "escalate", "close"}
CASE_STATUS_MAP = {
    "assign": "assigned",
    "acknowledge": "acknowledged",
    "escalate": "escalated",
    "close": "closed",
}


def _utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Pydantic schemas
# ---------------------------------------------------------------------------

class DmaMaster(BaseModel):
    dma_id: str = Field(..., pattern=DMA_ID_PATTERN)
    name: str
    zone_code: str
    centroid_lat: float
    centroid_lon: float
    population_est: Optional[int] = None
    pipe_km_est: Optional[float] = None
    parent_dma_id: Optional[str] = None


class DmaMetric(BaseModel):
    dma_id: str
    ts: str  # UTC ISO-8601 with Z
    metered_consumption_kl: float = Field(..., ge=0)
    night_flow_kl_h: float = Field(..., ge=0)
    inflow_kl: Optional[float] = Field(default=None, ge=0)
    data_quality_flags: List[str] = Field(default_factory=lambda: ["ok"])
    is_synthetic: bool = False
    source: str = "unknown"
    # `ground_truth_tag` is intentionally NOT a field: offline validation only.

    @field_validator("data_quality_flags")
    @classmethod
    def _flags_known(cls, v: List[str]) -> List[str]:
        return v or ["ok"]


class CitizenReport(BaseModel):
    report_id: str
    ts: str
    channel: str = "app"
    text: str = Field(..., max_length=2000)
    language: str = "en"
    landmark: Optional[str] = None
    dma_id_hint: Optional[str] = None
    lat: Optional[float] = None
    lon: Optional[float] = None
    duplicate_of: Optional[str] = None


class WorkOrder(BaseModel):
    wo_id: str
    dma_id: str
    opened_at: str
    type: str = "suspected_leak"
    status: str = "open"
    priority_hint: Optional[str] = None
    sla_hours_remaining: Optional[float] = None
    assignee_role: Optional[str] = None
    closed_at: Optional[str] = None
    resolution_code: Optional[str] = None
    notes: Optional[str] = None
    # extension: append-only audit history (never overwrites owner silently)
    audit_history: List[Dict[str, Any]] = Field(default_factory=list)


class PressureEvent(BaseModel):
    event_id: str
    dma_id: str
    ts_start: str
    ts_end: Optional[str] = None
    severity: str = "low"
    pressure_kpa: float
    sensor_id: Optional[str] = None
    feed_status: str = "live"


class CriticalSite(BaseModel):
    site_id: str
    name: str
    site_type: str = "other"
    dma_id: str
    lat: float
    lon: float


class Crew(BaseModel):
    crew_id: str
    crew_name: str
    crew_type: str = "acoustic_survey"
    assignee_role: Optional[str] = None
    shift: str = "day"
    shift_start: str
    shift_end: str
    status: str = "available"
    base_zone_code: Optional[str] = None
    max_jobs_per_shift: int = 1


class CaseTransition(BaseModel):
    action: str = Field(..., description="assign | acknowledge | escalate | close")
    owner: str
    notes: Optional[str] = ""
    resolution_code: Optional[str] = Field(
        default=None,
        description="Required when closing: leak_repaired | false_positive | billing_artifact | no_fault_found | duplicate | other",
    )

    @field_validator("action")
    @classmethod
    def _action_valid(cls, v: str) -> str:
        if v not in CASE_ACTIONS:
            raise ValueError(f"action must be one of {sorted(CASE_ACTIONS)}")
        return v


class CaseAuditEntry(BaseModel):
    ts: str
    action: str
    status: str
    owner: str
    notes: Optional[str] = ""
    resolution_code: Optional[str] = None


class CaseRecord(BaseModel):
    case_id: str
    dma_id: str
    status: str = "open"
    owner: str = "unassigned"
    audit: List[CaseAuditEntry] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# SQLAlchemy ORM + SQLite Case Database
# ---------------------------------------------------------------------------

class _Base(DeclarativeBase):
    pass


class CaseORM(_Base):
    __tablename__ = "cases"
    case_id = Column(String, primary_key=True)
    dma_id = Column(String, nullable=False, index=True)
    status = Column(String, nullable=False, default="open")
    owner = Column(String, nullable=False, default="unassigned")
    created_at = Column(String, nullable=False)
    updated_at = Column(String, nullable=False)


class CaseAuditORM(_Base):
    __tablename__ = "case_audit"
    id = Column(Integer, primary_key=True, autoincrement=True)
    case_id = Column(String, ForeignKey("cases.case_id"), nullable=False, index=True)
    ts = Column(String, nullable=False)
    action = Column(String, nullable=False)
    status = Column(String, nullable=False)
    owner = Column(String, nullable=False)
    notes = Column(Text, default="")
    resolution_code = Column(String, nullable=True)


def _case_to_dict(row: CaseORM, audit: List[CaseAuditORM]) -> Dict[str, Any]:
    return {
        "case_id": row.case_id,
        "dma_id": row.dma_id,
        "status": row.status,
        "owner": row.owner,
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        "audit": [
            {
                "ts": a.ts,
                "action": a.action,
                "status": a.status,
                "owner": a.owner,
                "notes": a.notes or "",
                "resolution_code": a.resolution_code,
            }
            for a in audit
        ],
    }


class CaseDatabase:
    """SQLite-backed human case store. Append-only audit; owner preserved.

    Resilience for modest concurrency: a reentrant lock serializes DB access,
    sessions are always closed before re-querying, and (for SQLite) a single
    shared connection (StaticPool) + check_same_thread=False avoids pool
    exhaustion / "database is locked" under threaded FastAPI handlers.
    """

    def __init__(self, db_url: str = "sqlite:///./aquapulse_cases.db"):
        connect_args: Dict[str, Any] = {"check_same_thread": False}
        engine_kwargs: Dict[str, Any] = {"future": True, "connect_args": connect_args}
        if db_url.startswith("sqlite"):
            from sqlalchemy.pool import StaticPool
            engine_kwargs["poolclass"] = StaticPool
        self.engine = create_engine(db_url, **engine_kwargs)
        self.SessionLocal = sessionmaker(bind=self.engine, expire_on_commit=False, future=True)
        _Base.metadata.create_all(self.engine)
        self._lock = __import__("threading").RLock()
        self.version: int = 0
        self._bulk_cache: Optional[Dict[str, Dict[str, Any]]] = None
        self._bulk_keys: Optional[set[str]] = None
        self._all_cache_ver: int = -1
        self._all_cache: List[Dict[str, Any]] = []

    # -- helpers -------------------------------------------------------
    def _session(self) -> Session:
        return self.SessionLocal()

    # -- public API ----------------------------------------------------
    def ensure_case(self, case_id: str, dma_id: str, owner: str = "unassigned") -> Dict[str, Any]:
        with self._lock:
            with self._session() as s:
                row = s.get(CaseORM, case_id)
                if row is None:
                    now = _utcnow_iso()
                    s.add(CaseORM(case_id=case_id, dma_id=dma_id, status="open",
                                  owner=owner, created_at=now, updated_at=now))
                    s.commit()
                    self.version += 1
                    self._bulk_cache = None
            return self.get_case(case_id)  # type: ignore[return-value]

    def get_case(self, case_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            with self._session() as s:
                row = s.get(CaseORM, case_id)
                if row is None:
                    return None
                audit = (s.query(CaseAuditORM)
                         .filter(CaseAuditORM.case_id == case_id)
                         .order_by(CaseAuditORM.id.asc()).all())
                return _case_to_dict(row, audit)

    def ensure_cases_bulk(self, pairs: List[tuple[str, str]], owner: str = "unassigned") -> Dict[str, Dict[str, Any]]:
        """Ensure all (case_id, dma_id) pairs exist and return {case_id: case_dict} in bulk."""
        with self._lock:
            pair_keys = {cid for cid, _ in pairs}
            if self._bulk_cache is not None and self._bulk_keys is not None and pair_keys.issubset(self._bulk_keys):
                return self._bulk_cache
            with self._session() as s:
                existing = {r.case_id: r for r in s.query(CaseORM).all()}
                now = _utcnow_iso()
                added = False
                for cid, dma_id in pairs:
                    if cid not in existing:
                        row = CaseORM(case_id=cid, dma_id=dma_id, status="open",
                                      owner=owner, created_at=now, updated_at=now)
                        s.add(row)
                        existing[cid] = row
                        added = True
                if added:
                    s.commit()
                    self.version += 1
                audits = s.query(CaseAuditORM).order_by(CaseAuditORM.id.asc()).all()
                by_cid: Dict[str, List[CaseAuditORM]] = {}
                for a in audits:
                    by_cid.setdefault(a.case_id, []).append(a)
                res = {cid: _case_to_dict(row, by_cid.get(cid, [])) for cid, row in existing.items()}
                self._bulk_cache = res
                self._bulk_keys = set(existing.keys())
                return res

    def sync_initial_cases(self, items: List[Dict[str, Any]]) -> int:
        """Bulk-insert missing cases (DMA, work-order, triage) in a single transaction."""
        with self._lock:
            with self._session() as s:
                existing_ids = {r[0] for r in s.query(CaseORM.case_id).all()}
                now = _utcnow_iso()
                added = 0
                new_cases = []
                new_audits = []
                for it in items:
                    cid = it["case_id"]
                    if cid in existing_ids:
                        continue
                    existing_ids.add(cid)
                    created = it.get("created_at") or now
                    updated = it.get("updated_at") or created
                    st = it.get("status") or "open"
                    owner = it.get("owner") or "unassigned"
                    new_cases.append(CaseORM(
                        case_id=cid, dma_id=it["dma_id"], status=st,
                        owner=owner, created_at=created, updated_at=updated,
                    ))
                    if it.get("initial_action"):
                        new_audits.append(CaseAuditORM(
                            case_id=cid, ts=updated, action=it["initial_action"],
                            status=st, owner=owner, notes=it.get("notes") or "",
                            resolution_code=it.get("resolution_code"),
                        ))
                    added += 1
                if added:
                    s.add_all(new_cases)
                    if new_audits:
                        s.add_all(new_audits)
                    s.commit()
                    self.version += 1
                    self._bulk_cache = None
                    self._bulk_keys = None
                return added

    def all_cases(self) -> List[Dict[str, Any]]:
        with self._lock:
            if self._all_cache_ver == self.version and self._all_cache:
                return self._all_cache
            with self._session() as s:
                rows = s.query(CaseORM).order_by(CaseORM.case_id.asc()).all()
                audits = s.query(CaseAuditORM).order_by(CaseAuditORM.id.asc()).all()
                by_cid: Dict[str, List[CaseAuditORM]] = {}
                for a in audits:
                    by_cid.setdefault(a.case_id, []).append(a)
                res = [_case_to_dict(r, by_cid.get(r.case_id, [])) for r in rows]
                self._all_cache = res
                self._all_cache_ver = self.version
                return res

    def sync_work_order_update(
        self, case_id: str, dma_id: str, status: str, owner: str,
        closed_at: str, resolution_code: Optional[str], notes: str = ""
    ) -> Optional[Dict[str, Any]]:
        with self._lock:
            with self._session() as s:
                row = s.get(CaseORM, case_id)
                if row is None:
                    row = CaseORM(case_id=case_id, dma_id=dma_id, status=status,
                                  owner=owner, created_at=closed_at, updated_at=closed_at)
                    s.add(row)
                else:
                    row.status = status
                    row.owner = owner or row.owner
                    row.updated_at = closed_at
                s.add(CaseAuditORM(
                    case_id=case_id, ts=closed_at, action="close" if status == "closed" else "update",
                    status=status, owner=row.owner, notes=notes or "", resolution_code=resolution_code,
                ))
                s.commit()
                self.version += 1
                self._bulk_cache = None
                self._bulk_keys = None
            return self.get_case(case_id)

    def transition(self, case_id: str, action: str, owner: str, notes: str = "",
                   resolution_code: Optional[str] = None) -> Dict[str, Any]:
        if action not in CASE_ACTIONS:
            raise ValueError(f"Invalid action {action!r}; must be one of {sorted(CASE_ACTIONS)}")
        now = _utcnow_iso()
        with self._lock:
            with self._session() as s:
                row = s.get(CaseORM, case_id)
                if row is None:
                    raise KeyError(case_id)
                new_status = CASE_STATUS_MAP[action]
                row.owner = owner
                row.status = new_status
                row.updated_at = now
                s.add(CaseAuditORM(case_id=case_id, ts=now, action=action, status=new_status,
                                   owner=owner, notes=notes or "", resolution_code=resolution_code))
                s.commit()
                self.version += 1
                self._bulk_cache = None
            return self.get_case(case_id)  # type: ignore[return-value]

    def reset(self) -> None:
        with self._lock:
            with self._session() as s:
                s.query(CaseAuditORM).delete()
                s.query(CaseORM).delete()
                s.commit()
                self.version += 1
                self._bulk_cache = None
                self._bulk_keys = None

    def export_audit(self) -> Dict[str, Any]:
        return {"exported_at": _utcnow_iso(), "cases": self.all_cases()}
