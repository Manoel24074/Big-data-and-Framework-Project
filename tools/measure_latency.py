# Part E (performance study) - end-to-end latency of the point alerts.
#
# Latency of one alert = alert_time - event_time
# (time when Spark published the alert - time when the event happened).
# We only look at point alerts (point_speed and harsh_braking) published during
# the last N minutes, so each test run is measured separately.
#
# Usage (from the repo root, with .venv active):
#   python tools/measure_latency.py 3        -> alerts of the last 3 minutes

import json
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from config import BOOTSTRAP_SERVERS, TOPIC_ALERTS

minutes = float(sys.argv[1])
since = datetime.now(timezone.utc) - timedelta(minutes=minutes)

# Read the whole topic alerts from the beginning
consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": "measure-latency",      # we never commit, so this group changes nothing
    "enable.auto.commit": False,
})
metadata = consumer.list_topics(TOPIC_ALERTS, timeout=10)
partitions = []
end_offsets = {}
for p in metadata.topics[TOPIC_ALERTS].partitions:
    low, high = consumer.get_watermark_offsets(TopicPartition(TOPIC_ALERTS, p), timeout=10)
    partitions.append(TopicPartition(TOPIC_ALERTS, p, low))
    end_offsets[p] = high
consumer.assign(partitions)

latencies = []
finished = set(p for p in end_offsets if end_offsets[p] == 0)
while len(finished) < len(end_offsets):
    msg = consumer.poll(5.0)
    if msg is None:
        break
    if msg.error():
        continue
    if msg.offset() >= end_offsets[msg.partition()] - 1:
        finished.add(msg.partition())
    try:
        alert = json.loads(msg.value())
    except json.JSONDecodeError:
        continue
    # keep only the point alerts
    if alert.get("alert_type") not in ("point_speed", "harsh_braking"):
        continue
    alert_time = datetime.fromisoformat(alert["alert_time"])
    event_time = datetime.fromisoformat(alert["event_time"])
    # keep only the alerts published during the last N minutes
    if alert_time < since:
        continue
    latencies.append((alert_time - event_time).total_seconds())
consumer.close()

if len(latencies) == 0:
    print("no point alert in the last", minutes, "minutes")
else:
    s = pd.Series(latencies)
    print("point alerts in the last", minutes, "minutes:", len(s))
    print("latency (s): median", round(s.median(), 2),
          "| p95", round(s.quantile(0.95), 2),
          "| max", round(s.max(), 2))
