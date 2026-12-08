"""Robustness test: send hostile messages (worse than the lab file) to a separate topic.

The lab producer is left alone; this is a separate test tool writing to fuzz.raw.
"""
import os

from confluent_kafka import Producer

CASES = [
    ("non_utf8_bytes",   b"\xff\xfe\x00\x81garbage"),
    ("empty_value",      b""),
    ("null_value",       None),                       # Kafka tombstone
    ("whitespace_only",  b"   \t "),
    ("json_array",       b'[{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":1}]'),
    ("json_number",      b"42"),
    ("json_null",        b"null"),
    ("json_string",      b'"hello"'),
    ("deep_nesting",     b"[" * 100000 + b"]" * 100000),
    ("count_bool",       b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":true}'),
    ("count_float",      b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":3.5}'),
    ("count_nan",        b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":NaN}'),
    ("count_infinity",   b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":Infinity}'),
    ("count_huge_int",   b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":' + b"9" * 5000 + b"}"),
    ("country_number",   b'{"ORIGIN_COUNTRY_NAME":123,"DEST_COUNTRY_NAME":"B","count":1}'),
    ("country_object",   b'{"ORIGIN_COUNTRY_NAME":{"x":1},"DEST_COUNTRY_NAME":"B","count":1}'),
    ("route_not_object", b'{"route":"A->B","count":1}'),
    ("utf8_bom",         b'\xef\xbb\xbf{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":1}'),
    ("duplicate_keys",   b'{"ORIGIN_COUNTRY_NAME":"A","DEST_COUNTRY_NAME":"B","count":1,"count":-1}'),
    ("unicode_names",    b'{"ORIGIN_COUNTRY_NAME":"C\xc3\xb4te d\'Ivoire","DEST_COUNTRY_NAME":"\xe6\x97\xa5\xe6\x9c\xac","count":7}'),
    ("valid_control",    b'{"ORIGIN_COUNTRY_NAME":"Fuzzland","DEST_COUNTRY_NAME":"Testonia","count":5}'),
]

p = Producer({"bootstrap.servers": os.getenv("BOOTSTRAP_SERVERS", "localhost:29092")})
for i, (name, value) in enumerate(CASES):
    p.produce("fuzz.raw", key=name.encode(), value=value)
    print(f"[fuzz] offset {i:>2} {name}")
p.flush(30)
print(f"[fuzz] sent {len(CASES)} messages to fuzz.raw")
