"""Data-quality consumer: reads raw flight records, validates them and routes them.

Pipeline per message:
  1. decode bytes as UTF-8          -> DLQ "not_utf8" on failure
  2. parse JSON safely              -> DLQ "invalid_json" on failure
  3. check it is a JSON object      -> DLQ "not_an_object"
  4. validate schema + data types   -> DLQ with a list of reasons
  5. route: valid / (repaired) / DLQ

Expected schema (one row of a flight summary):
    ORIGIN_COUNTRY_NAME : non-empty string
    DEST_COUNTRY_NAME   : non-empty string
    count               : integer >= 0   (booleans are NOT integers here)

Two modes:
  strict   No changes are made. A record is valid only if it already matches the schema
           exactly (no missing, extra or wrongly typed fields). Everything else goes to the DLQ.
  lenient  Safe, deterministic repairs are made and recorded in `_dq.repairs`:
             * numeric strings -> int ("1", "619 ")
             * lower-case country names -> Title Case ("croatia")
             * the legacy nested shape {"route":{"from","to"}} -> flat fields
             * unknown extra fields are dropped (and listed)
           Records that needed repairs go to the *repaired* topic, untouched valid records
           to the *valid* topic. Anything that cannot be repaired safely goes to the DLQ.
           A second record for an origin->dest route that was already accepted goes to
           the DLQ as "duplicate_route" (a summary should have one row per route).

The consumer never crashes on bad data: every per-message step is guarded and
every message ends up in exactly one output topic. Offsets are committed only
after the routed record has been delivered (at-least-once).

Usage:
    python consumer.py --mode strict|lenient [--idle-timeout 10] [--group ...]
                       [--input flights.raw] [--out-prefix flights]
"""
import argparse
import json
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer

REQUIRED = ("ORIGIN_COUNTRY_NAME", "DEST_COUNTRY_NAME", "count")
COUNTRY_FIELDS = ("ORIGIN_COUNTRY_NAME", "DEST_COUNTRY_NAME")


# --------------------------------------------------------------------------- validation
def parse(raw: bytes):
    """Return (obj, error_reason). Never raises."""
    if raw is None:
        return None, "empty_message"
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return None, "not_utf8"
    if not text.strip():
        return None, "empty_message"
    try:
        obj = json.loads(text)
    except (json.JSONDecodeError, ValueError, RecursionError):
        return None, "invalid_json"
    if not isinstance(obj, dict):
        return None, f"not_an_object:{type(obj).__name__}"
    return obj, None


def _is_int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def validate_strict(obj):
    """Return (record, reasons, repairs). strict = no repairs."""
    reasons = []
    for f in REQUIRED:
        if f not in obj:
            reasons.append(f"missing:{f}")
    extra = sorted(set(obj) - set(REQUIRED))
    if extra:
        reasons.append("unexpected_fields:" + ",".join(extra))
    for f in COUNTRY_FIELDS:
        if f in obj:
            v = obj[f]
            if v is None:
                reasons.append(f"null:{f}")
            elif not isinstance(v, str):
                reasons.append(f"wrong_type:{f}:{type(v).__name__}")
            elif not v.strip():
                reasons.append(f"empty:{f}")
    if "count" in obj:
        c = obj["count"]
        if c is None:
            reasons.append("null:count")
        elif not _is_int(c):
            reasons.append(f"wrong_type:count:{type(c).__name__}")
        elif c < 0:
            reasons.append("negative:count")
    return obj, reasons, []


def validate_lenient(obj):
    """Return (record, reasons, repairs). Repairs only what can be fixed without guessing."""
    rec = dict(obj)
    repairs = []

    # legacy nested shape {"route": {"from": .., "to": ..}, "count": ..}
    route = rec.get("route")
    if isinstance(route, dict) and "ORIGIN_COUNTRY_NAME" not in rec and "DEST_COUNTRY_NAME" not in rec:
        rec.pop("route")
        if "from" in route:
            rec["ORIGIN_COUNTRY_NAME"] = route["from"]
        if "to" in route:
            rec["DEST_COUNTRY_NAME"] = route["to"]
        repairs.append("flattened:route")

    # drop unknown fields (schema evolution / metadata noise)
    extra = sorted(set(rec) - set(REQUIRED))
    for f in extra:
        rec.pop(f)
    if extra:
        repairs.append("dropped_fields:" + ",".join(extra))

    # normalise country names
    for f in COUNTRY_FIELDS:
        v = rec.get(f)
        if isinstance(v, str):
            s = v.strip()
            if s and s == s.lower():
                s = s.title()
            if s != v:
                rec[f] = s
                repairs.append(f"normalised:{f}:{v!r}->{s!r}")

    # coerce numeric strings for count
    c = rec.get("count")
    if isinstance(c, str):
        s = c.strip()
        if s.lstrip("-").isdigit():
            rec["count"] = int(s)
            repairs.append(f"coerced:count:{c!r}->{rec['count']}")

    _, reasons, _ = validate_strict(rec)
    return rec, reasons, repairs


# --------------------------------------------------------------------------- main loop
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["strict", "lenient"], default="lenient")
    ap.add_argument("--input", default="flights.raw")
    ap.add_argument("--out-prefix", default="flights",
                    help="output topics are <prefix>.<mode>.valid|repaired|dlq")
    ap.add_argument("--group", default=None, help="consumer group (default: dq-<mode>)")
    ap.add_argument("--idle-timeout", type=float, default=10.0,
                    help="stop after N seconds without messages (0 = run forever)")
    ap.add_argument("--bootstrap", default=os.getenv("BOOTSTRAP_SERVERS", "localhost:29092"))
    args = ap.parse_args()

    topics = {
        "valid": f"{args.out_prefix}.{args.mode}.valid",
        "repaired": f"{args.out_prefix}.{args.mode}.repaired",
        "dlq": f"{args.out_prefix}.{args.mode}.dlq",
    }
    validate = validate_strict if args.mode == "strict" else validate_lenient
    group = args.group or f"dq-{args.mode}"

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all",
                         "enable.idempotence": True})
    consumer.subscribe([args.input])

    stats = Counter()
    reasons_count = Counter()
    seen_routes = {}          # (origin, dest) -> offset of the accepted record (lenient only)
    last_msg = time.time()
    print(f"[consumer] mode={args.mode} group={group} input={args.input} -> {topics}")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                if args.idle_timeout and time.time() - last_msg > args.idle_timeout:
                    break
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"[consumer] kafka error: {msg.error()}", file=sys.stderr)
                continue
            last_msg = time.time()
            stats["consumed"] += 1

            try:
                obj, err = parse(msg.value())
                if err:
                    record, reasons, repairs = None, [err], []
                else:
                    record, reasons, repairs = validate(obj)

                if not reasons and args.mode == "lenient":
                    route = (record["ORIGIN_COUNTRY_NAME"], record["DEST_COUNTRY_NAME"])
                    if route in seen_routes:
                        reasons = [f"duplicate_route:first_at_offset_{seen_routes[route]}"]
                    else:
                        seen_routes[route] = msg.offset()
            except Exception as e:     # last line of defence: never crash on one message
                record, reasons, repairs = None, [f"consumer_exception:{type(e).__name__}"], []

            meta = {"source_topic": msg.topic(), "source_partition": msg.partition(),
                    "source_offset": msg.offset(), "mode": args.mode,
                    "processed_at": datetime.now(timezone.utc).isoformat()}
            if reasons:
                dest = "dlq"
                raw = msg.value()
                out = {"raw": raw.decode("utf-8", "replace") if raw is not None else None,
                       "errors": reasons, "_dq": meta}
                for r in reasons:
                    reasons_count[r.split(":")[0]] += 1
            elif repairs:
                dest = "repaired"
                out = dict(record, _dq=dict(meta, repairs=repairs))
            else:
                dest = "valid"
                out = record

            stats[dest] += 1
            producer.produce(topics[dest], key=msg.key(),
                             value=json.dumps(out, ensure_ascii=False).encode())
            producer.poll(0)
            detail = reasons or repairs or ""
            print(f"[consumer] offset {msg.offset():>3} -> {dest:<8} {detail}")

            # at-least-once: make sure the routed record is written before committing input offset
            producer.flush(10)
            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
        consumer.close()

    print("\n[consumer] ===== summary =====")
    print(f"[consumer] mode={args.mode} consumed={stats['consumed']} valid={stats['valid']} "
          f"repaired={stats['repaired']} dlq={stats['dlq']}")
    for r, n in reasons_count.most_common():
        print(f"[consumer]   dlq reason {r:<20} {n}")


if __name__ == "__main__":
    main()
