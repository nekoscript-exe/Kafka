#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --wait --wait-timeout 120 kafka mongo
for topic in telemetria-iot telemetria-bruta alertas-criticas; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:29092 --create --if-not-exists \
    --topic "$topic" --partitions 1 --replication-factor 1
done
docker compose exec -T mongo mongosh --quiet --eval 'db.adminCommand({ping: 1})'
