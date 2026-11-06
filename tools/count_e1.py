# Part E.1 - Count what is intact, lost or duplicated after a crash of the streaming job.
#
# It compares:
#   - the valid events sent to Kafka (topic vehicle_events)
#   - the events written in the Parquet files (data/events)
#   - the alerts published in the topic alerts
#
# An event can be missing from the Parquet files for two reasons:
#   - it arrived more than 2 minutes late (the watermark drops it on purpose)
#   - it was really lost
# To tell them apart, we look at the Kafka timestamp (when the message arrived)
# minus the event_time (when the event happened).
#
# Usage (from the repo root, with .venv active):
#   python tools/count_e1.py

import json
from datetime import datetime

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from config import BOOTSTRAP_SERVERS, TOPIC_EVENTS, TOPIC_ALERTS, EVENTS_DIR

WATERMARK_SECONDS = 120   # 2-minute watermark of the streaming job
FIELDS = ["event_id", "vehicle_id", "event_time", "latitude", "longitude",
          "speed_kmh", "fuel_level_pct", "harsh_braking"]


def read_topic(topic):
    """Read a whole topic from the beginning and return the list of messages."""
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "count-e1",          # we never commit, so this group changes nothing
        "enable.auto.commit": False,
    })
    metadata = consumer.list_topics(topic, timeout=10)

    # Start every partition at its first offset, and note where it ends
    partitions = []
    end_offsets = {}
    for p in metadata.topics[topic].partitions:
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        partitions.append(TopicPartition(topic, p, low))
        end_offsets[p] = high
    consumer.assign(partitions)

    messages = []
    finished = set(p for p in end_offsets if end_offsets[p] == 0)
    while len(finished) < len(end_offsets):
        msg = consumer.poll(5.0)
        if msg is None:
            break
        if msg.error():
            continue
        messages.append(msg)
        if msg.offset() >= end_offsets[msg.partition()] - 1:
            finished.add(msg.partition())
    consumer.close()
    return messages


def is_valid(event):
    """Same rules as the streaming job: all fields present, readable time, speed 0-250."""
    for field in FIELDS:
        if event.get(field) is None:
            return False
    try:
        datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%S.%f%z")
    except (ValueError, TypeError):
        return False
    return 0 <= event["speed_kmh"] <= 250


# 1. Valid events sent to Kafka, with how late each one arrived
valid_ids = set()
late_ids = set()
for msg in read_topic(TOPIC_EVENTS):
    try:
        event = json.loads(msg.value())
    except json.JSONDecodeError:
        continue                      # broken JSON: goes to the DLQ
    if not is_valid(event):
        continue                      # invalid: goes to the DLQ
    valid_ids.add(event["event_id"])
    event_time = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%S.%f%z")
    arrival_time = msg.timestamp()[1] / 1000          # Kafka timestamp, in seconds
    if arrival_time - event_time.timestamp() > WATERMARK_SECONDS:
        late_ids.add(event["event_id"])

# 2. Events written in the Parquet files
parquet = pd.read_parquet(str(EVENTS_DIR), columns=["event_id"])
parquet_ids = set(parquet["event_id"])
parquet_duplicates = len(parquet) - len(parquet_ids)

# 3. Events missing from the Parquet files, split in two groups
missing = valid_ids - parquet_ids
missing_late = missing & late_ids          # dropped on purpose by the watermark
missing_lost = missing - late_ids          # really lost

# 4. Alerts: total and duplicates (same alert_id published twice)
alerts = []
for msg in read_topic(TOPIC_ALERTS):
    try:
        alerts.append(json.loads(msg.value()))
    except json.JSONDecodeError:
        pass
alerts_df = pd.DataFrame(alerts)

print("=== Parquet ===")
print("valid distinct events sent to Kafka :", len(valid_ids))
print("rows in Parquet                      :", len(parquet))
print("distinct event_id in Parquet         :", len(parquet_ids))
print("duplicated rows in Parquet           :", parquet_duplicates)
print("missing, late > 2 min (watermark)    :", len(missing_late))
print("missing, really lost                 :", len(missing_lost))

print("=== Alerts ===")
if len(alerts_df) > 0:
    for alert_type, group in alerts_df.groupby("alert_type"):
        total = len(group)
        distinct = group["alert_id"].nunique()
        print(alert_type, ": total", total, "| distinct", distinct, "| duplicates", total - distinct)
else:
    print("no alerts")
