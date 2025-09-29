#!/usr/bin/env bash
set -euo pipefail

# Creates topics used by the labs
# - my-events (3 partitions)
# - my-aggregates (3 partitions)

compose() {
  if command -v docker-compose >/dev/null 2>&1; then
    docker-compose "$@"
  else
    docker compose "$@"
  fi
}

echo "Ensuring Kafka container is healthy..."
if ! compose ps --services >/dev/null 2>&1; then
  echo "Docker Compose stack not running. Start with: docker compose up -d" >&2
  exit 1
fi

echo "Creating topics (idempotent)..."
compose exec -T kafka bash -lc '
  set -e
  BS="localhost:9092"
  KAFKA_BIN="/opt/bitnami/kafka/bin"
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
    --topic my-events --partitions 3 --replication-factor 1
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BS" --create --if-not-exists \
    --topic my-aggregates --partitions 3 --replication-factor 1
  echo "\nTopics now:" 
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BS" --list
'

echo "Done."
