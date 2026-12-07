#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  1|2) docker compose exec -T mongo mongosh --quiet --file /dev/stdin < "scripts/mongo_0$1.js" ;;
  *) echo "Uso: $0 {1|2}" >&2; exit 2 ;;
esac
