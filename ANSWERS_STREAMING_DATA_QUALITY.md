# Answers — Kafka Streaming & Data Quality Lab

Every number in this file comes from a run against the real Docker setup (Kafka 3.9.0, KRaft, single
broker). The raw output is in [`results/`](results/).

## 0. What the lab provided and what I had to add

The instructor repo contains a README with four TO-DOs and three constraints, a dirty input file
`flights_summary.json` (56 lines), and **empty** `producer.py`, `consumer.py` and `docker-compose.yml`.
The lab has a single mixed clean/dirty dataset, not separate "clean" and "dirty" phases. I ran it
through two consumer policies instead, **strict** and **lenient**, and added a robustness (fuzz) phase
with input that is worse than the lab file.

| File | What it does |
|---|---|
| `docker-compose.yml` | `apache/kafka:3.9.0` in KRaft mode (no ZooKeeper), host port **29092** (9092/19092 are in use by other labs), auto topic creation **off**; plus an `app` image (python 3.11 + confluent-kafka 2.6.1) |
| `producer.py` | Sends each line of the file **as raw bytes, unchanged**: no parsing, stripping or fixing. Key = line number. `acks=all`, idempotent |
| `consumer.py` | Parse → validate → route, in `--mode strict` or `--mode lenient` |
| `scripts/create_topics.sh` | Creates `<prefix>.raw` and `<prefix>.<mode>.<valid\|repaired\|dlq>` |
| `scripts/dump_topics.py` | Read-only dump of a topic from offset 0 (evidence for `results/`) |
| `scripts/fuzz_injector.py` | Separate test tool that writes 21 hostile messages to `fuzz.raw` (the lab producer is untouched) |

## 1. The four TO-DOs

### 1.1 Parse JSON safely
`parse()` in `consumer.py` never raises. It returns `(obj, reason)` and handles, in order:
- `None` value (Kafka tombstone) or whitespace-only value → `empty_message`
- bytes that are not UTF-8 → `not_utf8`
- `json.JSONDecodeError`, `ValueError` and `RecursionError` → `invalid_json`
- valid JSON that is not an object (`[...]`, `42`, `null`, `"hello"`) → `not_an_object:<type>`

On the lab file, 3 lines failed to parse (`results/02_consumer_strict_docker.txt`, offsets 8, 50, 51):
`THIS_IS_NOT_JSON`, the truncated Italy record (missing `}`), and `BROKEN_JSON_LINE`.

### 1.2 Validate schema and data types
Target schema: `ORIGIN_COUNTRY_NAME` and `DEST_COUNTRY_NAME` are non-empty strings, and `count` is an int ≥ 0.
`bool` is explicitly **not** accepted as an int, because in Python `True` is an `int` subclass.
Every violation is collected, not only the first one, e.g. offset 10 in strict mode got
`['missing:ORIGIN_COUNTRY_NAME', 'missing:DEST_COUNTRY_NAME', 'unexpected_fields:route']`.

### 1.3 Detect invalid records — results on `flights_summary.json`

| | consumed | valid | repaired | DLQ |
|---|---|---|---|---|
| **strict** (`results/02_consumer_strict_docker.txt`) | 56 | 30 | 0 | 26 |
| **lenient** (`results/03_consumer_lenient_docker.txt`) | 56 | 30 | 7 | 19 |

Of the 56 lines, **only 30 (54%) are clean as delivered**. Strict DLQ reason counts (one record can have
several reasons): wrong_type 8, unexpected_fields 5, missing 5, null 3, negative 3, invalid_json 3, empty 1.

All 26 records that strict mode rejected, and what lenient mode did with each one (line = offset + 1):

| off | record (short) | strict | lenient |
|---|---|---|---|
| 1 | `croatia`, count `"1"` | wrong_type:count | **repaired** → `Croatia`, `1` |
| 2 | Ireland, `"extra":"legacy"` | unexpected_fields | **repaired** (field dropped) |
| 3 | origin `null` | null | DLQ null |
| 4 | US→Egypt `-15` | negative | DLQ negative |
| 5 | India `"sixty-two"` | wrong_type | DLQ wrong_type |
| 7 | Grenada, no DEST | missing | DLQ missing |
| 8 | `THIS_IS_NOT_JSON` | invalid_json | DLQ invalid_json |
| 10 | `{"route":{"from","to"}}` | missing×2 + unexpected | **repaired** (flattened) |
| 11 | Moldova count `null` | null | DLQ null |
| 13 | Marshall Islands `"39"` | wrong_type | **repaired** → `39` |
| 14 | DEST `""` | empty | DLQ empty |
| 17 | Paraguay `"note":"estimated"` | unexpected_fields | **repaired** (field dropped) |
| 18 | Algeria, no count | missing | DLQ missing |
| 23 | Pakistan `"12"` | wrong_type | **repaired** → `12` |
| 32 | Samoa `"twenty-five"` | wrong_type | DLQ wrong_type |
| 38 | US→US `-370002` | negative | DLQ negative |
| 40 | US→Mexico `"7140"` | wrong_type | **repaired** → `7140` |
| 42 | France count `null` | null | DLQ null |
| 44 | Germany `"one thousand"` | wrong_type | DLQ wrong_type |
| 46 | Japan + `schema_version:2` | unexpected_fields | DLQ **duplicate_route** (of 45) |
| 48 | Canada + `source:manual` | unexpected_fields | DLQ **duplicate_route** (of 47) |
| 49 | Canada, no count | missing | DLQ missing |
| 50 | Italy, truncated JSON | invalid_json | DLQ invalid_json |
| 51 | `BROKEN_JSON_LINE` | invalid_json | DLQ invalid_json |
| 53 | Brazil `"619 "` | wrong_type | DLQ **duplicate_route** (of 52) |
| 55 | UK `-1970` | negative | DLQ negative |

### 1.4 Route records to the appropriate Kafka topic

| Topic | Content | Messages (`results/02b_03b_topic_dumps_docker.txt`) |
|---|---|---|
| `flights.raw` | untouched input | 56 |
| `flights.strict.valid` | records that already match the schema | 30 |
| `flights.strict.dlq` | `{"raw", "errors", "_dq"}` | 26 |
| `flights.lenient.valid` | untouched valid records | 30 |
| `flights.lenient.repaired` | fixed records + `_dq.repairs` audit trail | 7 |
| `flights.lenient.dlq` | `{"raw", "errors", "_dq"}` | 19 |

A DLQ record keeps the **original raw text**, the list of errors, and the source topic, partition and offset, so
it can be inspected and replayed. Example repaired record:
```json
{"ORIGIN_COUNTRY_NAME": "Croatia", "DEST_COUNTRY_NAME": "United States", "count": 1,
 "_dq": {"source_offset": 1, "mode": "lenient",
         "repairs": ["normalised:ORIGIN_COUNTRY_NAME:'croatia'->'Croatia'", "coerced:count:'1'->1"]}}
```
Every input message ends up in exactly one output topic: 30+26 = 56 and 30+7+19 = 56.

## 2. Constraints

| Constraint | How it is met |
|---|---|
| Must not modify the producer | The shipped producer was empty, so I wrote one that is deliberately "dumb" and sends each line byte for byte. All quality logic is in the consumer. Robustness tests use a **separate** tool (`fuzz_injector.py`) |
| Must not modify the input files | `flights_summary.json` is identical to the instructor's copy. Repairs happen only in the lenient output topic, and the raw topic keeps the original |
| Consumer must not crash on bad data | Checked in experiment 6 (below): 21 hostile messages, both modes exit code 0, 21/21 routed. A per-message `try/except` makes sure a bug turns into a DLQ record with reason `consumer_exception` instead of crashing the consumer |

## 3. Extra experiments

### Exp 4 — restart with the same consumer group (`results/04_restart_same_group.txt`)
Offsets are committed **manually, only after the routed record has been flushed** (at-least-once).
After restarting `dq-lenient`: `consumed=0`. `kafka-consumer-groups --describe` shows `CURRENT-OFFSET 56,
LOG-END-OFFSET 56, LAG 0` for both `dq-strict` and `dq-lenient`, so nothing was processed twice.

### Exp 5 — same code from the local `.venv` (`results/05_local_venv_run.txt`)
The producer and both consumers ran on the Mac (Python 3.9, `localhost:29092`) into the `venv.*` topics. The summaries
match exactly (strict 30/0/26, lenient 30/7/19). I hashed each output topic's payloads (without the `_dq`
timestamps) for Docker vs .venv, and all 5 pairs are **IDENTICAL**, so the routing is deterministic.

### Exp 6 — fuzz / robustness (`results/06_fuzz_robustness_docker.txt`)
21 messages that are worse than the lab file. Both modes: `consumed=21 valid=2 dlq=19`, `[exit code 0]`.

| case | result | note |
|---|---|---|
| `\xff\xfe…` bytes | `not_utf8` | |
| empty / `None` tombstone / whitespace | `empty_message` (3) | a `None` value would crash a naive `.decode()` |
| `[...]`, `42`, `null`, `"hello"` | `not_an_object:*` (4) | valid JSON, wrong shape |
| 100 000-level nesting (200 KB) | `invalid_json` | Python raises **RecursionError**, not JSONDecodeError, so catching only JSONDecodeError would crash |
| 5 000-digit `count` | `invalid_json` | Python 3.11 raises **ValueError** (int max 4300 digits) |
| `count: true` | `wrong_type:count:bool` | passes a naive `isinstance(x, int)` check |
| `NaN`, `Infinity`, `3.5` | `wrong_type:count:float` | Python's `json` **accepts** `NaN`/`Infinity`, which is not standard JSON |
| UTF-8 BOM prefix | `invalid_json` | could be stripped by a lenient rule (not done) |
| duplicate key `"count":1,"count":-1` | `negative:count` | JSON parsers silently keep the **last** value |
| `Côte d'Ivoire` → `日本` | valid | Unicode is preserved (`ensure_ascii=False`) |

## 4. Observations and reflection

1. **Strict and lenient agree on what is clean.** Both valid topics contain the same 30 records
   (identical hash in exp 5, Σcount = 397 624). Lenient mode only *adds* 7 repaired records
   (Σcount = 7 582: 1 + 344 + 40 + 39 + 6 + 12 + 7 140). In this file, strict mode loses about 1.9% of
   passenger volume. Most of it comes from one record: US→Mexico `"7140"`, rejected only because the number is quoted.

2. **Not every problem is a schema problem.** Strict mode removed the 3 duplicate routes (Japan, Canada,
   Brazil) only by accident, because the second copy also had an extra field or a quoted count. After lenient mode repaired
   them they became schema-valid, so I needed a separate semantic rule (`duplicate_route`) to stop
   them reaching the clean topic. Schema validation and business-rule validation are different layers.

3. **Repair only what is unambiguous.** `"39"` → `39` and `croatia` → `Croatia` are safe.
   `"sixty-two"`, `"one thousand"`, `null` or a missing count are not: guessing would invent data, so they
   go to the DLQ. Negative counts could be a sign error or a correction record (`370002` is followed by
   `-370002`, which looks like a reversal), so the consumer does not guess.

4. **Dropping extra fields is a policy decision.** `schema_version: 2` suggests schema evolution, not
   garbage. A schema registry (Avro/Protobuf/JSON Schema) would handle that properly. Dropping the field
   silently would hide a producer upgrade, which is why every drop is recorded in `_dq.repairs`.

5. **Things I accepted on purpose:** `count: 0` (US→Anguilla) is accepted, because zero flights is a plausible value.
   `United States → United States` (370 002) is accepted, because it is domestic traffic and that row exists in the real dataset.
   In strict mode, lower-case `croatia` would pass if its count had been an int: casing is a normalisation
   issue, not a type error.

6. **Limits of the duplicate check.** `seen_routes` is kept in memory, so it is lost on restart and not shared
   between consumers of different partitions. In production you would key the topic by route and use a
   compacted topic or a state store (Kafka Streams / Flink keyed state). It is also "first wins".
   If the first copy of a route had been the wrong one, the correct one would be rejected.

7. **Delivery semantics.** Commit-after-flush gives at-least-once: a crash between `flush` and
   `commit` would re-route a message twice. Exactly-once would need a transactional producer
   (`send_offsets_to_transaction`). I kept it simple and flush per message, which is fine for 56 records.
   At high volume you would batch the flushes.

8. **Typical DLQ uses.** The DLQ is useful as a feedback channel. Grouped by reason, it tells the producer
   team exactly what to fix: 8 type errors, 5 missing fields and 3 unparseable lines in strict mode.
