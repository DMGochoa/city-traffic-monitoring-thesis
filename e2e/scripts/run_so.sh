#!/usr/bin/env bash
# F4 con segunda opinión OLMoCR (1 cámara real, carros.mp4, --realtime).
# Requiere: `run_e2e.sh up` (o el compose levantado) y el worker en otra terminal:
#   python e2e/second_opinion/olmocr_worker.py
#
#   bash e2e/scripts/run_so.sh off "1 2 3"        # línea base en la misma sesión (sin derivar)
#   bash e2e/scripts/run_so.sh 0.6 "1 2 3"        # umbral 0.6, corridas r1..r3
#   bash e2e/scripts/run_so.sh 1.01 "1"           # derivar todos los recortes (cota superior)
#   PREFIX=f4sov2 bash e2e/scripts/run_so.sh ...   # prefijo de run_id (v2 del aplicador)
set -euo pipefail
E2E="$(cd "$(dirname "$0")/.." && pwd)"; if command -v cygpath >/dev/null; then E2E="$(cygpath -m "$E2E")"; fi
REPO="$(cd "$E2E/.." && pwd)"
if [[ -x "$REPO/venv/Scripts/python.exe" ]]; then PY="$REPO/venv/Scripts/python.exe"; else PY="$REPO/venv/bin/python"; fi
export PYTHONIOENCODING=utf-8
thr="${1:?umbral u off}"; reps="${2:-1}"
mkdir -p "$E2E/results/raw/tmp"
for r in $reps; do
  if [[ "$thr" == "off" ]]; then
    run="${PREFIX:-f4so}_off_r$r"; soarg=(); cthr=-1
    notes="F4-SO: linea base sin segunda opinion, misma sesion; video real, 1 camara, realtime"
  else
    run="${PREFIX:-f4so}_t${thr}_r$r"; soarg=(--so-threshold "$thr"); cthr="$thr"
    notes="F4-SO: segunda opinion OLMoCR umbral $thr; video real, 1 camara, realtime; plate en PG tras correccion"
  fi
  "$PY" "$E2E/scripts/sample_resources.py" --run-id "$run" & SP=$!
  "$PY" "$E2E/sensor/edge_sensor.py" --run-id "$run" --mode realtime --camera-id 1001 "${soarg[@]}"
  "$PY" "$E2E/second_opinion/collect_so.py" --run-id "$run" --threshold "$cthr"
  "$PY" "$E2E/scripts/collect_run.py" --run-id "$run" --mode realtime --n-cameras 1 --notes "$notes"
  touch "$E2E/results/raw/tmp/stop_$run"; wait "$SP" 2>/dev/null || true
done
