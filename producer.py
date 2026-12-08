"""Producer — replays flights_summary.json into Kafka, line by line, *unchanged*.

The lab ships an empty producer.py. This one is deliberately "dumb": it does not
parse, validate, strip or fix anything. Every line of the input file (including
the broken ones) is sent as raw UTF-8 bytes to the raw topic, so all data-quality
work has to happen in the consumer.

Usage:
    python producer.py [--file flights_summary.json] [--topic flights.raw] [--delay 0.05]
"""
import argparse
import os
import time

from confluent_kafka import Producer


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--file", default="flights_summary.json")
    p.add_argument("--topic", default="flights.raw")
    p.add_argument("--delay", type=float, default=0.05, help="seconds between messages")
    p.add_argument("--bootstrap", default=os.getenv("BOOTSTRAP_SERVERS", "localhost:29092"))
    args = p.parse_args()

    producer = Producer({"bootstrap.servers": args.bootstrap, "acks": "all",
                         "enable.idempotence": True})
    delivered, failed = [], []

    def on_delivery(err, msg):
        (failed if err else delivered).append((err, msg))

    sent = 0
    with open(args.file, "rb") as f:
        for lineno, raw in enumerate(f, start=1):
            value = raw.rstrip(b"\r\n")   # only the line terminator is removed
            if not value:
                continue
            producer.produce(args.topic, value=value, key=str(lineno).encode(),
                             on_delivery=on_delivery)
            producer.poll(0)
            sent += 1
            print(f"[producer] line {lineno:>3} -> {args.topic}: {value.decode('utf-8', 'replace')}")
            time.sleep(args.delay)

    producer.flush(30)
    print(f"[producer] sent={sent} delivered={len(delivered)} failed={len(failed)} topic={args.topic}")


if __name__ == "__main__":
    main()
