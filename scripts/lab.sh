#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case "${1:-}" in
  preparar)
    docker compose pull kafka-local kafka-2 kafka-3
    docker compose build gateway
    docker compose up -d --no-build
    ;;
  iniciar)
    docker compose up -d --no-build --pull never
    ;;
  parar)
    docker compose stop
    ;;
  probar)
    docker compose exec -T gateway python -m tests.seguridad
    docker compose exec -T gateway python -m tests.integracion
    ;;
  kafka)
    shift
    docker compose exec -T gateway python -m kafka.practica "$@"
    ;;
  retencion)
    docker compose exec -T gateway python -m kafka.practica retencion
    ;;
  commit-manual)
    lab_run="run-$(date +%s)-$RANDOM"
    code=0
    docker compose exec -T -e "LAB_RUN=$lab_run" gateway python -m kafka.practica crash || code=$?
    test "$code" = 23
    docker compose exec -T -e "LAB_RUN=$lab_run" gateway python -m kafka.practica commit-manual
    ;;
  failover|reintentos)
    exercise=$1
    lab_run="$exercise-$(date +%s)-$RANDOM"
    leader=$(docker compose exec -T kafka-local /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic pedidos |
      awk '/Partition:[[:space:]]+0[[:space:]]/ {for (i=1;i<NF;i++) if ($i=="Leader:") print $(i+1)}')
    case "$leader" in
      1) service=kafka-local ;;
      2|3) service=kafka-$leader ;;
      *) echo 'No se pudo identificar al líder de pedidos/0'; exit 1 ;;
    esac
    echo "Líder inicial de pedidos/0: broker $leader ($service)"
    if [[ "$exercise" == failover ]]; then
      bash scripts/lab.sh kafka failover "$lab_run"
      trap 'docker compose start "$service" >/dev/null' EXIT
      docker compose kill "$service"
      bash scripts/lab.sh kafka esperar-lider "$leader"
      docker compose start "$service"
      bash scripts/lab.sh kafka esperar-isr
      bash scripts/lab.sh kafka contar "$lab_run" 1
    else
      lab_log=$(mktemp)
      trap 'docker compose unpause "$service" >/dev/null 2>&1 || true; rm -f "$lab_log"' EXIT
      docker compose exec -T -e LAB_KAFKA_DEBUG=1 gateway python -m kafka.practica reintento "$lab_run" >"$lab_log" 2>&1 &
      producer_pid=$!
      for attempt in {1..50}; do
        if grep -qF 'Productor listo para la pausa' "$lab_log"; then break; fi
        if [[ "$attempt" == 50 ]] || ! kill -0 "$producer_pid" 2>/dev/null; then
          tail -20 "$lab_log"
          exit 1
        fi
        sleep 0.2
      done
      docker compose pause "$service"
      sleep 5
      docker compose unpause "$service"
      wait "$producer_pid" || { tail -20 "$lab_log"; exit 1; }
      grep -im 2 -E 'timed out ProduceRequest|Message timed out|retrying' "$lab_log"
      grep -F 'productor idempotente' "$lab_log"
      bash scripts/lab.sh kafka contar "$lab_run" 1
    fi
    ;;
  degradacion)
    trap 'docker compose start ms-reservas >/dev/null' EXIT
    docker compose stop ms-reservas
    docker compose exec -T gateway python -m tests.degradacion
    ;;
  *)
    printf '%s\n' "Uso: bash scripts/lab.sh preparar|iniciar|parar|probar|kafka|retencion|commit-manual|failover|reintentos|degradacion"
    exit 2
    ;;
esac
