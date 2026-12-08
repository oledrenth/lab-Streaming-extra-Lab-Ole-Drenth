# Kafka Streaming & Data Quality Lab

## Context
In real-world streaming systems, data is often **dirty, inconsistent, and unreliable**.
This lab simulates a realistic Kafka streaming pipeline where students must **clean and validate streaming JSON data**.



## TO DO
Your consumer must:

Parse JSON safely

Validate schema and data types

Detect invalid records

Route records to the appropriate Kafka topic

## Constraints

You must not modify the producer

You must not modify the input files

Your consumer must not crash on bad data

---

## Quick start (solution by Ole Drenth)

Answers, observations and reflection: [`ANSWERS_STREAMING_DATA_QUALITY.md`](ANSWERS_STREAMING_DATA_QUALITY.md).
Raw output of every experiment: [`results/`](results/).

Kafka runs on `localhost:29092` (from the Mac) and `kafka:9092` (inside Docker).

```bash
# 1. Infrastructure: Kafka 3.9 (KRaft) + Python app image
docker compose up -d kafka
docker compose --profile app build app
./scripts/create_topics.sh flights venv fuzz      # auto topic creation is disabled

# 2. Everything in Docker
docker compose --profile app run --rm app python producer.py                    # 56 raw lines -> flights.raw
docker compose --profile app run --rm app python consumer.py --mode strict      # -> flights.strict.{valid,dlq}
docker compose --profile app run --rm app python consumer.py --mode lenient     # -> flights.lenient.{valid,repaired,dlq}
docker compose --profile app run --rm app python scripts/dump_topics.py flights.lenient.valid flights.lenient.repaired flights.lenient.dlq

# 3. Robustness (fuzz) test: hostile messages to fuzz.raw
docker compose --profile app run --rm app python scripts/fuzz_injector.py
docker compose --profile app run --rm app python consumer.py --mode lenient --input fuzz.raw --out-prefix fuzz --group fuzz-lenient

# 4. Same code from a local .venv
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python producer.py --topic venv.raw --delay 0
.venv/bin/python consumer.py --mode lenient --input venv.raw --out-prefix venv --group venv-lenient

# 5. Clean up
docker compose down -v
```

The consumer stops after `--idle-timeout` seconds without messages (default 10; `0` = run forever).
Consumer groups commit their offsets, so a second run with the same `--group` processes nothing new.
Use a new `--group` to process the topic again.
