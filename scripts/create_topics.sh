#!/usr/bin/env bash
# Create (idempotently) the raw input topic and the routed output topics for both consumer modes.
set -euo pipefail
TOPICS=(flights.raw
        flights.strict.valid flights.strict.dlq
        flights.lenient.valid flights.lenient.repaired flights.lenient.dlq)
for t in "${TOPICS[@]}"; do
  docker exec sdq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1
done
docker exec sdq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
