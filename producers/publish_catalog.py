"""Part A.1 - publish the 40-vehicle catalog to the compacted topic fleet_catalog."""
import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # repo root, for `import config`

from confluent_kafka import Producer
from config import BOOTSTRAP_SERVERS, TOPIC_CATALOG

REGIONS = ["Paris", "Lyon", "Marseille", "Lille", "Toulouse"]
VEHICLE_TYPES = ["van", "truck", "refrigerated_truck", "motorbike"]
PAYLOAD_KG = {"motorbike": 500, "van": 1000, "refrigerated_truck": 1500, "truck": 3000}
NUM_VEHICLES = 40
LETTERS = "ABCDEFGHJKLMNPQRSTVWXYZ"


def build_catalog():
    rng = random.Random(42)  # fixed seed -> identical catalog on every run
    records = []
    for i in range(1, NUM_VEHICLES + 1):
        vtype = rng.choice(VEHICLE_TYPES)
        plate = (f"{rng.choice(LETTERS)}{rng.choice(LETTERS)}-{rng.randint(100, 999)}-"
                 f"{rng.choice(LETTERS)}{rng.choice(LETTERS)}")
        records.append({
            "vehicle_id": f"V{i:04d}",
            "plate": plate,
            "vehicle_type": vtype,
            "home_region": REGIONS[(i - 1) % len(REGIONS)],  # 8 vehicles per region
            "max_payload_kg": PAYLOAD_KG[vtype],
        })
    return records


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,  # no duplicates / reordering on retries
        "acks": "all",
    })
    delivered, errors = [], []

    def on_delivery(err, msg):
        (errors if err else delivered).append(err or msg.key())

    for record in build_catalog():
        producer.produce(TOPIC_CATALOG, key=record["vehicle_id"],
                         value=json.dumps(record), on_delivery=on_delivery)
    not_sent = producer.flush(30)

    print(f"{len(delivered)} delivered, {len(errors)} errors, {not_sent} not sent -> {TOPIC_CATALOG}")
    if errors or not_sent:
        sys.exit(1)


if __name__ == "__main__":
    main()