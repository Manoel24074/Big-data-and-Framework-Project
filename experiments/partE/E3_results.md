# E3 - Kafka broker stopped for 1 minute - observations

Broker stopped at 16:18:28 (docker stop capstone-kafka),
restarted 60 s later at 16:19:31 (docker start).
Simulator at 20 events/s, streaming job and notifier running.

Simulator (producer): it did not crash. librdkafka logged "Disconnected" then
"Connection refused" and retried by itself; messages waited in its local queue and were
sent when the broker came back. There is no "delivery failed" line in its log: no message
was lost, because the outage (about 60 s) is shorter than the delivery timeout
(delivery.timeout.ms / message.timeout.ms, 300 s by default).

Notifier (consumer group alerts-notifier): poll() returned nothing and the client logged
connection errors. After about 10 s without an answer from the group coordinator it
revoked its own partitions ("Consumer group session timed out after 10017 ms",
REVOKED [0, 1, 2]), because session.timeout.ms = 10000. When the broker came back it
rejoined the group (ASSIGNED [0, 1, 2]) and continued from its committed offset.

Spark streaming job: it did NOT survive. At 16:19:29 the query stopped with
"TimeoutException: Timeout of 60000ms expired before the position for partition
vehicle_events-N could be determined" and "Task failed 1 times; aborting job".
The Kafka consumers of the Spark source wait at most 60 s (default.api.timeout.ms), and the
outage plus the broker start-up time was longer than that. In local mode a failed task is
not retried (spark.task.maxFailures = 1), and a stopped Structured Streaming query does not
restart by itself. This differs from the hypothesis, which expected the query might survive.

After a manual restart, Spark resumed from its checkpoint and processed the backlog
(about 13 minutes of events) with no loss:

| | Value |
|---|---|
| Valid distinct events sent to Kafka | 100,567 |
| Rows in Parquet | 99,149 |
| Duplicated rows in Parquet | 0 |
| Missing, late > 2 min (watermark) | 1,418 |
| Missing, really lost | 0 |
| Duplicated alerts | 0 |

The late-event count went down (1,675 before the restart, 1,418 after): the backlog was
processed in one large micro-batch, and the watermark is only updated at the end of a batch,
so some events that would normally be too late were accepted.

Settings that control this behaviour: on the producer, delivery.timeout.ms,
message.timeout.ms, retries, retry.backoff.ms and queue.buffering.max.messages; on the
consumer, session.timeout.ms and reconnect.backoff.ms; on Spark, the Kafka source option
kafka.default.api.timeout.ms, spark.task.maxFailures (or local[*, N]), and an external
supervisor to restart the query automatically (systemd, Kubernetes, or an Airflow task).
