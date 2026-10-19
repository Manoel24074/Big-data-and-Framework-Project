"""Part A.2 - alerts notifier: group alerts-notifier, manual commit, cooperative-sticky."""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # repo root, for `import config`

from confluent_kafka import Consumer, KafkaException
from config import BOOTSTRAP_SERVERS, TOPIC_ALERTS, ALERTS_GROUP


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", default="notifier", help="label for this instance in the logs")
    name = parser.parse_args().name

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": ALERTS_GROUP,
        "partition.assignment.strategy": "cooperative-sticky",
        "enable.auto.commit": False,      # we commit manually, after handling the alert
        "auto.offset.reset": "earliest",
        "session.timeout.ms": 10000,      # a killed instance is detected within ~10 s
    })

    def parts(ps):
        return sorted(p.partition for p in ps)

    def on_assign(c, ps):
        c.incremental_assign(ps)  # cooperative protocol: incremental, not full assign
        print(f"[{name}] ASSIGNED +{parts(ps)} -> owns {parts(c.assignment())}", flush=True)

    def on_revoke(c, ps):
        c.incremental_unassign(ps)
        print(f"[{name}] REVOKED  -{parts(ps)} -> owns {parts(c.assignment())}", flush=True)

    consumer.subscribe([TOPIC_ALERTS], on_assign=on_assign, on_revoke=on_revoke)
    print(f"[{name}] started, group={ALERTS_GROUP}, topic={TOPIC_ALERTS}", flush=True)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[{name}] Kafka error: {msg.error()}", flush=True)
                if msg.error().fatal():
                    break
                continue

            # --- handle the alert ---
            try:
                a = json.loads(msg.value())
                print(f"[{name}] ALERT {a.get('alert_type')} vehicle={a.get('vehicle_id')} "
                      f"region={a.get('region')} id={a.get('alert_id')} details={a.get('details')} "
                      f"(partition {msg.partition()}, offset {msg.offset()})", flush=True)
            except json.JSONDecodeError:
                print(f"[{name}] malformed alert skipped (partition {msg.partition()}, "
                      f"offset {msg.offset()})", flush=True)

            # --- commit only AFTER the alert is handled (at-least-once) ---
            try:
                consumer.commit(message=msg, asynchronous=False)
            except KafkaException as e:
                print(f"[{name}] commit failed (rebalance?): {e}", flush=True)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()  # leaves the group cleanly


if __name__ == "__main__":
    main()