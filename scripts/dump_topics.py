"""Print every message of the given topics from the beginning (read-only, no group commits)."""
import os
import sys
import uuid

from confluent_kafka import Consumer, TopicPartition

bootstrap = os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")
for topic in sys.argv[1:]:
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"dump-{uuid.uuid4()}",
                  "enable.auto.commit": False})
    low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    c.assign([TopicPartition(topic, 0, low)])
    print(f"===== {topic} ({high - low} messages) =====")
    n = 0
    while n < high - low:
        m = c.poll(5.0)
        if m is None:
            break
        if m.error():
            continue
        n += 1
        print(f"{m.offset():>3} | {m.value().decode('utf-8', 'replace') if m.value() is not None else None}")
    c.close()
