# Part D.2 - DAG kafka_lag_monitor (runs every 5 minutes)
#
# Measures the lag of the consumer group alerts-notifier on the topic alerts:
#   lag of a partition = last offset of the partition - offset committed by the group
# If the total lag is above LAG_THRESHOLD, a consumer_lag_high alert is published.
#
# We only READ the committed offsets of the group: we do not subscribe,
# so we do not join the group and we do not disturb the notifier (no rebalance).

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.decorators import task

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config import (BOOTSTRAP_SERVERS, TOPIC_ALERTS, ALERTS_GROUP, LAG_THRESHOLD,
                    PLATFORM_KEY, ALERT_CONSUMER_LAG_HIGH)


with DAG(
    dag_id="kafka_lag_monitor",
    start_date=datetime(2026, 10, 1),
    schedule="*/5 * * * *",
    catchup=False,          # an old lag measure is useless: only the current one matters
    max_active_runs=1,
) as dag:

    @task
    def measure_lag():
        from confluent_kafka import Consumer, TopicPartition

        # Same group id as the notifier, but no subscribe(): we only read its committed offsets
        consumer = Consumer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": ALERTS_GROUP,
            "enable.auto.commit": False,
        })

        # List of the partitions of the topic alerts
        metadata = consumer.list_topics(TOPIC_ALERTS, timeout=10)
        partitions = []
        for p in metadata.topics[TOPIC_ALERTS].partitions:
            partitions.append(TopicPartition(TOPIC_ALERTS, p))

        # Offsets committed by the group alerts-notifier
        committed = consumer.committed(partitions, timeout=10)

        lag_per_partition = {}
        for tp in committed:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            if tp.offset < 0:
                # the group has never committed on this partition: everything is behind
                lag = high - low
            else:
                lag = high - tp.offset
            lag_per_partition[str(tp.partition)] = lag

        consumer.close()

        total_lag = sum(lag_per_partition.values())
        print("lag per partition:", lag_per_partition, "total:", total_lag)
        return {"total_lag": total_lag, "lag_per_partition": lag_per_partition}

    @task
    def alert_if_too_high(lag):
        if lag["total_lag"] <= LAG_THRESHOLD:
            print("lag", lag["total_lag"], "<=", LAG_THRESHOLD, ": no alert")
            return

        from confluent_kafka import Producer

        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        # Format of CONTRACTS.md, section 2
        alert = {
            "alert_id": ALERT_CONSUMER_LAG_HIGH + ":" + ALERTS_GROUP + ":" + now,
            "alert_type": ALERT_CONSUMER_LAG_HIGH,
            "vehicle_id": None,
            "region": None,
            "event_time": None,
            "alert_time": now,
            "details": {
                "group": ALERTS_GROUP,
                "total_lag": lag["total_lag"],
                "lag_per_partition": lag["lag_per_partition"],
                "threshold": LAG_THRESHOLD,
            },
        }
        producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS,
                             "enable.idempotence": True, "acks": "all"})
        producer.produce(TOPIC_ALERTS, key=PLATFORM_KEY, value=json.dumps(alert))
        if producer.flush(30) > 0:
            raise Exception("alert not delivered")
        print("consumer_lag_high alert published:", alert)

    alert_if_too_high(measure_lag())
