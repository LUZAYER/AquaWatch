#!/usr/bin/env bash
# Bring up the AquaWatch website (Docker Compose).
#
#   ./up.sh              # build if needed, start detached, wait for health
#   ./up.sh --build      # force a rebuild first (BuildKit)
#   ./up.sh --foreground # run in the foreground (logs streamed)
#
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

BUILD=1
FOREGROUND=0
for arg in "$@"; do
  case "$arg" in
    --build) BUILD=1 ;;
    --no-build) BUILD=0 ;;
    --foreground|-f) FOREGROUND=1 ;;
    -h|--help)
      sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "Unknown option: $arg" >&2; exit 2 ;;
  esac
done

if ! command -v docker >/dev/null 2>&1; then
  echo "error: docker is not installed or not on PATH" >&2
  exit 1
fi

if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  DC=(docker-compose)
else
  echo "error: docker compose (v2) or docker-compose is required" >&2
  exit 1
fi

# First run: create local env file from the documented template (never a secret).
if [[ ! -f .env && -f .env.example ]]; then
  cp .env.example .env
  echo "Created .env from .env.example (edit it to set secrets / Google Maps key)."
fi

export DOCKER_BUILDKIT=1
export COMPOSE_DOCKER_CLI_BUILD=1

if [[ "$FOREGROUND" -eq 1 ]]; then
  exec "${DC[@]}" up --build
fi

if [[ "$BUILD" -eq 1 ]]; then
  echo "Building image (BuildKit)…"
  "${DC[@]}" build
fi

echo "Starting AquaWatch…"
"${DC[@]}" up -d --remove-orphans

# Wait for the health endpoint so "up" means actually usable.
URL="http://127.0.0.1:${AQUAPULSE_PORT:-8000}"
printf 'Waiting for %s/healthz ' "$URL"
for _ in $(seq 1 60); do
  if curl -fsS --max-time 2 "$URL/healthz" >/dev/null 2>&1; then
    echo "— ready"
    echo
    echo "  Operator console : $URL/"
    echo "  Login / register : $URL/login  ·  $URL/register"
    echo "  Public pages     : $URL/public  ·  $URL/about  ·  $URL/privacy  ·  $URL/customize"
    echo "  Health / metrics : $URL/healthz  ·  $URL/metrics"
    echo
    echo "First account created at /register becomes admin; later sign-ups are viewers."
    echo "Stop with: ./down.sh"
    exit 0
  fi
  printf '.'
  sleep 1
done

echo
echo "warning: container started but /healthz did not answer within 60s." >&2
echo "Check logs with: ${DC[*]} logs --tail=100" >&2
exit 1
