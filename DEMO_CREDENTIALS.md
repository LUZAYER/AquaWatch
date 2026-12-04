# Demo credentials (local only)

These accounts exist in the Docker Compose state volume (`aquapulse-state`) on this
machine. They are **demo credentials for local testing only** — never use them in
a real deployment, and never commit real secrets.

| Username  | Password        | Role        | Can do |
|-----------|-----------------|-------------|--------|
| `owner`   | `Sup3rSecret!`  | `admin`     | Everything: cases, scenarios, ingest, fault switches, user roles, prefs |
| `viewer1` | `ViewerPass1!`  | `coordinator` | Assign/acknowledge/escalate/close cases, replay scenarios, ingest, prefs |

Sign in at **http://127.0.0.1:8000/login** (or the console at `/`).

Notes:

- The first account registered on a clean volume becomes `admin`; later
  self-registrations are read-only `viewer` until an admin assigns a role.
- These passwords were created during verification. Change them by editing the
  users DB or, simplest, reset the volume and register fresh:
  ```bash
  ./down.sh --clean
  ./up.sh
  ```
  Then register the first account (becomes admin).
- For a non-interactive bootstrap, set `AQUAPULSE_ADMIN_USER` and
  `AQUAPULSE_ADMIN_PASSWORD` in `.env` before `./up.sh`. The user is created only
  if it does not already exist.
- The auth DB lives in the Docker volume at `/app/state/aquapulse_auth.db`.
  Passwords are bcrypt-hashed; this file records the demo credentials for
  convenience, not the storage format.
