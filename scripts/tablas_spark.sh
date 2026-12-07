#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  conteo|ventana) ;;
  *) echo "Uso: $0 {conteo|ventana} [archivo_de_log]" >&2; exit 2 ;;
esac

leer() {
  if [[ -n "${2:-}" ]]; then
    cat "$2"
  else
    docker compose logs --no-color --no-log-prefix "spark-$1"
  fi
}

# Conserva las dos últimas tablas completas con al menos una fila.
leer "$@" | awk '
  /^Batch: [0-9]+$/ { lote=$0; tabla=""; bordes=0; filas=0 }
  /^\+-/ && lote != "" {
    tabla=tabla $0 "\n"
    bordes++
    if (bordes == 3 && filas > 0) {
      previa=ultima
      ultima=lote "\n" tabla
    }
  }
  /^\|/ && bordes > 0 && bordes < 3 {
    tabla=tabla $0 "\n"
    if (bordes == 2) filas++
  }
  END {
    if (previa == "") {
      print "Espera a que Spark imprima dos tablas con alertas." > "/dev/stderr"
      exit 1
    }
    printf "%s\n%s", previa, ultima
  }'
