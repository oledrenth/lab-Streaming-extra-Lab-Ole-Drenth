#!/usr/bin/env bash
# Create (idempotently) <prefix>.raw and <prefix>.<strict|lenient>.<valid|repaired|dlq>
# for every prefix given (default: flights). Auto topic creation is disabled on the broker.
set -euo pipefail
PREFIXES=("$@"); [ ${#PREFIXES[@]} -eq 0 ] && PREFIXES=(flights)
for p in "${PREFIXES[@]}"; do
  for t in "$p.raw" "$p".{strict,lenient}.{valid,repaired,dlq}; do
    docker exec sdq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
      --create --if-not-exists --topic "$t" --partitions 1 --replication-factor 1 2>&1 | grep -v WARNING || true
  done
done
docker exec sdq-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
