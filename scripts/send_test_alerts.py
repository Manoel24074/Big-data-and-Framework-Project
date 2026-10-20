"""Sends 6 test alerts (contract format) to `alerts`, one key per vehicle."""
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from confluent_kafka import Producer
from config import BOOTSTRAP_SERVERS, TOPIC_ALERTS

producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
for i in range(1, 7):
    vid = f"V{i:04d}"
    alert = {"alert_id": f"point_speed:test-{i}", "alert_type": "point_speed", "vehicle_id": vid,
             "region": "Paris", "event_time": now, "alert_time": now,
             "details": {"speed_kmh": 130 + i}}
    producer.produce(TOPIC_ALERTS, key=vid, value=json.dumps(alert))
producer.flush()
print("6 test alerts sent")