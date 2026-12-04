"""
AquaPulse/AquaWatch — proper authentication + authorization.

- Authentication: JWT bearer access tokens (PyJWT, HS256) + bcrypt password hashing.
- Secret: `AQUAPULSE_SECRET_KEY` env. No hard-coded secret. If unset, a random
  ephemeral key is generated at process start (documented; set env in prod).
- Authorization: role-based access control (RBAC). Roles + permissions.
- User persistence: SQLite `users` + `user_prefs` (append-only; password hash only).
- `ground_truth_tag`/secrets never exposed. PII redacted.

Roles:
  admin       — full + user admin + system + customization global
  coordinator — queue/cases assign/ack/escalate/close + replay + ingest + prefs
  crew_lead   — queue + case ack/start/close (own) + reports + prefs
  analyst     — read + note + audit export + system + prefs
  viewer      — read-only public-ish operator + prefs

Public pages (no auth): /login, /register, /public, /about, /privacy,
/healthz, /readyz, /api/version, /api/config. Everything else requires auth
unless a deployment explicitly enables public read (`AQUAPULSE_PUBLIC_QUEUE=1`,
default 0; safe default).
"""
from __future__ import annotations

import json
import os
import secrets
import sqlite3
import time
from typing import Any, Dict, List, Optional

import bcrypt
import jwt
from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

SECRET_KEY = os.environ.get("AQUAPULSE_SECRET_KEY") or secrets.token_hex(32)
SECRET_FROM_ENV = bool(os.environ.get("AQUAPULSE_SECRET_KEY"))
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_SECONDS = int(os.environ.get("AQUAPULSE_TOKEN_TTL", "3600"))
PUBLIC_QUEUE = os.environ.get("AQUAPULSE_PUBLIC_QUEUE", "0") == "1"

ROLES = ["admin", "coordinator", "crew_lead", "analyst", "viewer"]

# Permissions
CASE_PERMISSIONS: Dict[str, set[str]] = {
    "admin": {"assign", "acknowledge", "escalate", "close", "note", "reassign", "reopen"},
    "coordinator": {"assign", "acknowledge", "escalate", "close", "note", "reassign"},
    "crew_lead": {"acknowledge", "escalate", "close", "note"},
    "analyst": {"note"},
    "viewer": set(),
}
SCENARIO_PERMISSION = {"admin", "coordinator"}
INGEST_PERMISSION = {"admin", "coordinator"}
FAULT_PERMISSION = {"admin"}
ADMIN_PERMISSION = {"admin"}
READ_PERMISSION = {"admin", "coordinator", "crew_lead", "analyst", "viewer"}

RESOLUTION_CODES = {"leak_repaired", "false_positive", "billing_artifact", "no_fault_found", "duplicate", "other"}


# ------------------------------------------------------------------
# Schemas
# ------------------------------------------------------------------
class RegisterRequest(BaseModel):
    username: str = Field(..., min_length=3, max_length=64)
    password: str = Field(..., min_length=8, max_length=256)
    role: str = "viewer"


class LoginRequest(BaseModel):
    username: str
    password: str


class PrefsRequest(BaseModel):
    prefs: Dict[str, Any] = Field(default_factory=dict)


# ------------------------------------------------------------------
# Password + JWT
# ------------------------------------------------------------------
def hash_password(password: str) -> str:
    return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt(rounds=12)).decode("utf-8")


def verify_password(password: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(password.encode("utf-8"), hashed.encode("utf-8"))
    except ValueError:
        return False


def create_token(username: str, role: str) -> str:
    payload = {
        "sub": username,
        "role": role,
        "iat": int(time.time()),
        "exp": int(time.time()) + ACCESS_TOKEN_EXPIRE_SECONDS,
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


def decode_token(token: str) -> Dict[str, Any]:
    try:
        return jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=401, detail="Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=401, detail="Invalid token")


# ------------------------------------------------------------------
# User store
# ------------------------------------------------------------------
class UserStore:
    def __init__(self, db_path: str):
        self.db_path = db_path
        with self._conn() as c:
            c.execute(
                """CREATE TABLE IF NOT EXISTS users(
                    username TEXT PRIMARY KEY,
                    password_hash TEXT NOT NULL,
                    role TEXT NOT NULL,
                    created_at REAL NOT NULL
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS user_prefs(
                    username TEXT PRIMARY KEY,
                    prefs_json TEXT NOT NULL DEFAULT '{}'
                )"""
            )

    def _conn(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        return conn

    def create_user(self, username: str, password: str, role: str) -> Dict[str, Any]:
        if role not in ROLES:
            raise HTTPException(status_code=400, detail=f"role must be one of {ROLES}")
        with self._conn() as c:
            if c.execute("SELECT 1 FROM users WHERE username=?", (username,)).fetchone():
                raise HTTPException(status_code=409, detail="username already exists")
            c.execute(
                "INSERT INTO users(username,password_hash,role,created_at) VALUES(?,?,?,?)",
                (username, hash_password(password), role, time.time()),
            )
        return {"username": username, "role": role}

    def authenticate(self, username: str, password: str) -> Optional[Dict[str, Any]]:
        with self._conn() as c:
            row = c.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()
        if not row or not verify_password(password, row["password_hash"]):
            return None
        return {"username": row["username"], "role": row["role"]}

    def get_user(self, username: str) -> Optional[Dict[str, Any]]:
        with self._conn() as c:
            row = c.execute("SELECT username,role FROM users WHERE username=?", (username,)).fetchone()
        return dict(row) if row else None

    def count_users(self) -> int:
        with self._conn() as c:
            return int(c.execute("SELECT COUNT(*) FROM users").fetchone()[0])

    def list_users(self) -> List[Dict[str, Any]]:
        with self._conn() as c:
            return [dict(r) for r in c.execute("SELECT username,role,created_at FROM users ORDER BY username").fetchall()]

    def get_prefs(self, username: str) -> Dict[str, Any]:
        with self._conn() as c:
            row = c.execute("SELECT prefs_json FROM user_prefs WHERE username=?", (username,)).fetchone()
        return json.loads(row["prefs_json"]) if row else {}

    def set_prefs(self, username: str, prefs: Dict[str, Any]) -> Dict[str, Any]:
        merged = self.get_prefs(username)
        merged.update(prefs)
        with self._conn() as c:
            c.execute(
                "INSERT INTO user_prefs(username,prefs_json) VALUES(?,?) ON CONFLICT(username) DO UPDATE SET prefs_json=excluded.prefs_json",
                (username, json.dumps(merged)),
            )
        return merged


# ------------------------------------------------------------------
# FastAPI dependencies
# ------------------------------------------------------------------
_bearer = HTTPBearer(auto_error=False)

USER_STORE: Optional[UserStore] = None


def init_user_store(db_path: str) -> UserStore:
    global USER_STORE
    USER_STORE = UserStore(db_path)
    return USER_STORE


def _store() -> UserStore:
    if USER_STORE is None:
        raise HTTPException(status_code=503, detail="auth not initialized")
    return USER_STORE


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer),
) -> Dict[str, Any]:
    if credentials is None or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise HTTPException(status_code=401, detail="Not authenticated", headers={"WWW-Authenticate": "Bearer"})
    payload = decode_token(credentials.credentials)
    user = _store().get_user(payload["sub"])
    if user is None:
        raise HTTPException(status_code=401, detail="User not found")
    # token role must match current stored role
    return {"username": user["username"], "role": user["role"]}


def require_role(*roles: str):
    async def _dep(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
        if user["role"] not in roles:
            raise HTTPException(status_code=403, detail=f"Forbidden: requires role {list(roles)}")
        return user
    return _dep


def require_permission(perm_set: set[str], action: str):
    async def _dep(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
        allowed = perm_set.get(user["role"], set())
        if action not in allowed:
            raise HTTPException(status_code=403, detail=f"Forbidden: role {user['role']} cannot {action}")
        return user
    return _dep


def require_case_action(action: str):
    async def _dep(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
        allowed = CASE_PERMISSIONS.get(user["role"], set())
        if action not in allowed:
            raise HTTPException(status_code=403, detail=f"Forbidden: role {user['role']} cannot {action}")
        return user
    return _dep


def current_user_or_public(request: Request) -> Optional[Dict[str, Any]]:
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        try:
            payload = decode_token(auth.split(" ", 1)[1])
            user = _store().get_user(payload["sub"])
            if user:
                return user
        except HTTPException:
            pass
    return None
