#!/usr/bin/env bash
# Orquestación del prototipo de extremo a extremo (Git Bash en Windows o Linux).
#
#   bash e2e/scripts/run_e2e.sh up                 # F0: Kafka + topic + PostgreSQL + Spark streaming
#   bash e2e/scripts/run_e2e.sh f1                 # F1: sensor fuera de línea (sin Kafka) + comparación
#   bash e2e/scripts/run_e2e.sh f4 [reps]          # F4: 1 cámara real, --realtime, punta a punta
#   bash e2e/scripts/run_e2e.sh f5a "1 2 4 8"      # F5a: N sensores de video simulados en la misma GPU
#   bash e2e/scripts/run_e2e.sh f5b "100 1000 ..." # F5b: replay del histórico simulado a tasas crecientes
#   bash e2e/scripts/run_e2e.sh queries            # F3: W1-W5 sobre lo ingerido (PostgreSQL y Spark)
#   bash e2e/scripts/run_e2e.sh outputs            # F6: tablas .tex y figuras SVG desde los CSV
#   bash e2e/scripts/run_e2e.sh down               # detiene los contenedores (conserva volúmenes)
#
# RUN_PREFIX (opcional) antepone un prefijo a los run_id de f4/f5a/f5b y limita F3 a esas
# corridas (p. ej. RUN_PREFIX=act_ para la serie medida con el código actual).
set -euo pipefail
# MSYS_NO_PATHCONV=1 solo para docker las rutas para Python se pasan en formato mixto.
E2E="$(cd "$(dirname "$0")/.." && pwd)"; if command -v cygpath >/dev/null; then E2E="$(cygpath -m "$E2E")"; fi
REPO="$(cd "$E2E/.." && pwd)"
if [[ -x "$REPO/venv/Scripts/python.exe" ]]; then PY="$REPO/venv/Scripts/python.exe"; else PY="$REPO/venv/bin/python"; fi
export PYTHONIOENCODING=utf-8
SESSION_ID="${SESSION_ID:-s1}"
export SESSION_ID
RP="${RUN_PREFIX:-}"
export RUN_PREFIX="$RP"

sampler_start() { "$PY" "$E2E/scripts/sample_resources.py" --run-id "$1" & SAMPLER_PID=$!; }
sampler_stop()  { touch "$E2E/results/raw/tmp/stop_$1"; wait "$SAMPLER_PID" 2>/dev/null || true; }

cmd="${1:-help}"; shift || true
case "$cmd" in
  up)
    (cd "$E2E" && MSYS_NO_PATHCONV=1 docker compose up -d kafka kafka-init postgres && MSYS_NO_PATHCONV=1 docker compose up -d spark-stream)
    ;;
  f1)
    "$PY" "$E2E/sensor/edge_sensor.py" --run-id f1_fast_nokafka_v2 --mode fast --no-kafka
    "$PY" "$E2E/scripts/f1_check.py" --run-id f1_fast_nokafka_v2
    ;;
  f4)
    reps="${1:-3}"
    for r in $(seq 1 "$reps"); do
      run="${RP}f4_rt_r$r"
      sampler_start "$run"
      "$PY" "$E2E/sensor/edge_sensor.py" --run-id "$run" --mode realtime --camera-id 1001
      "$PY" "$E2E/scripts/collect_run.py" --run-id "$run" --mode realtime --n-cameras 1 \
           --notes "F4: video real carros.mp4, 1 camara, realtime"
      sampler_stop "$run"
    done
    ;;
  f5a)
    for n in ${1:-1 2 4 8}; do
      run="${RP}f5a_cam$n"
      start=$("$PY" -c "import time; print(time.time() + 25 + 6*$n)")
      sampler_start "$run"
      pids=()
      for i in $(seq 0 $((n-1))); do
        cam=$((1001+i))
        st=$("$PY" -c "print($start + 2.0*$i)")
        "$PY" "$E2E/sensor/edge_sensor.py" --run-id "$run" --mode realtime --camera-id "$cam" --start-at "$st" &
        pids+=($!)
      done
      for p in "${pids[@]}"; do wait "$p"; done
      "$PY" "$E2E/scripts/collect_run.py" --run-id "$run" --mode realtime --n-cameras "$n" \
           --notes "F5a: $n sensores SIMULADOS (mismo video, camera_id distinto, desfase 2 s) en 1 GPU"
      sampler_stop "$run"
    done
    ;;
  f5b)
    offset="${OFFSET:-0}"   # fila inicial del histórico (para continuar una serie interrumpida)
    for rate in ${1:-100 1000 5000 10000 25000 50000}; do
      run="${RP}f5b_r${rate}${RUN_SUFFIX:-}"
      dur="${DURATION:-60}"
      sampler_start "$run"
      "$PY" "$E2E/sensor/replay_producer.py" --run-id "$run" --rate "$rate" --duration "$dur" --offset-rows "$offset"
      "$PY" "$E2E/scripts/collect_run.py" --run-id "$run" --mode replay --target-eps "$rate" \
           --notes "F5b: replay del historico SIMULADO de Pereira (no camaras reales)" --timeout 1800
      sampler_stop "$run"
      offset=$((offset + rate*dur))
    done
    ;;
  queries)
    (cd "$E2E" && MSYS_NO_PATHCONV=1 docker compose --profile batch run --rm -e RUN_PREFIX="$RP" spark-batch \
        /opt/spark/bin/spark-submit --driver-memory 12g /e2e/serving/run_workloads.py)
    ;;
  outputs)
    "$PY" "$E2E/build_e2e_outputs.py"
    ;;
  down)
    (cd "$E2E" && MSYS_NO_PATHCONV=1 docker compose down)
    ;;
  *)
    sed -n '2,13p' "$0"
    ;;
esac
