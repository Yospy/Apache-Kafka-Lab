#!/usr/bin/env bash
set -euo pipefail

# Simple passthrough to kafka-console-consumer.sh inside the container
# Usage examples:
#   scripts/console_consumer.sh my-events --from-beginning

compose() {
  if command -v docker-compose >/dev/null 2>&1; then
    docker-compose "$@"
  else
    docker compose "$@"
  fi
}

topic=${1:-}
shift || true

if [[ -z "${topic}" ]]; then
  echo "Usage: $0 <topic> [args...]" >&2
  exit 1
fi

compose exec -T kafka bash -lc "/opt/bitnami/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ${topic} $*"
