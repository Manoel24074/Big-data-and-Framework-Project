import json
import random
from confluent_kafka import Producer


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for record {msg.key()}: {err}")
    else:
        print(f"Catalog record {msg.key()} successfully produced to {msg.topic()} [partition {msg.partition()}]")


def publish_vehicle_catalog():
    conf = {
        'bootstrap.servers': 'localhost:9092',
        'acks': 'all',
        'enable.idempotence': True
    }
    producer = Producer(conf)
    topic = 'vehicle_catalog'

    regions = ['Paris', 'Lyon', 'Marseille', 'Lille', 'Toulouse']
    types_weights = [('sedan', 0.4), ('suv', 0.3), ('truck', 0.2), ('van', 0.1)]

    random.seed(42)

    for i in range(1, 41):
        vehicle_id = f"V{i:04d}"
        region = random.choice(regions)
        vehicle_type = random.choices(
            [t[0] for t in types_weights],
            weights=[t[1] for t in types_weights]
        )[0]
        max_weight_kg = random.randint(1500, 3500)

        record = {
            "vehicle_id": vehicle_id,
            "region": region,
            "vehicle_type": vehicle_type,
            "max_weight_kg": max_weight_kg
        }

        producer.produce(
            topic,
            key=vehicle_id,
            value=json.dumps(record),
            callback=delivery_report
        )

    producer.flush()
    print("All 40 catalog records published successfully.")


if __name__ == "__main__":
    publish_vehicle_catalog()