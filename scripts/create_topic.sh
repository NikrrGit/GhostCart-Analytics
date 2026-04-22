#!/usr/bin/env bash
# Creates the three PulseModa topics using rpk (Redpanda CLI).
set -e

KAFKA_CONTAINER="pulsemoda-kafka"

echo "Waiting for Redpanda to be ready..."
until docker exec "$KAFKA_CONTAINER" rpk cluster info > /dev/null 2>&1; do
  echo "  ...not ready yet, retrying in 3s"
  sleep 3
done
echo "Redpanda is ready."

create_topic() {
  local TOPIC=$1
  echo "Creating topic: $TOPIC"
  docker exec "$KAFKA_CONTAINER" rpk topic create "$TOPIC" \
    --partitions 1 \
    --replicas 1 || echo "  (topic may already exist, continuing)"
}

create_topic "raw-clickstream-events"
create_topic "enriched-events"
create_topic "pipeline-dlq"

echo ""
echo "Done. Current topics:"
docker exec "$KAFKA_CONTAINER" rpk topic list

# NOTE: In production this would be 12 partitions, RF=3 on separate brokers.