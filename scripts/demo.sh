#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  1) servicios=(consumidor-iot productor-iot) ;;
  2) servicios=(filtro-alertas consumidor-mongodb productor-sensor) ;;
  3) servicios=(filtro-alertas consumidor-mongodb productor-sensor spark-conteo spark-ventana) ;;
  *) echo "Uso: $0 {1|2|3}" >&2; exit 2 ;;
esac
./scripts/iniciar.sh
if ! docker image inspect kafka-academico-app:3.5.8 >/dev/null 2>&1; then
  docker compose build herramientas
fi
docker compose up -d --no-build "${servicios[@]}"
echo "Logs: docker compose logs -f ${servicios[*]}"
