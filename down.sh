#!/usr/bin/env bash
# Stop the AquaWatch website (Docker Compose).
#
#   ./down.sh           # stop containers (keeps data volume)
#   ./down.sh --clean   # stop and delete containers + the state volume
#
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

CLEAN=0
for arg in "$@"; do
  case "$arg" in
    --clean|--volumes) CLEAN=1 ;;
    -h|--help)
      sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *) echo "Unknown option: $arg" >&2; exit 2 ;;
  esac
done

if docker compose version >/dev/null 2>&1; then
  DC=(docker compose)
elif command -v docker-compose >/dev/null 2>&1; then
  DC=(docker-compose)
else
  echo "error: docker compose (v2) or docker-compose is required" >&2
  exit 1
fi

if [[ "$CLEAN" -eq 1 ]]; then
  echo "Stopping AquaWatch and removing containers + state volume…"
  "${DC[@]}" down -v --remove-orphans
  echo "Removed. Next ./up.sh starts from a clean database (first account becomes admin)."
else
  echo "Stopping AquaWatch (state volume kept)…"
  "${DC[@]}" down --remove-orphans
  echo "Stopped. Start again with ./up.sh"
fi
