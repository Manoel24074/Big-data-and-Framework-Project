# E2 - alerts notifier stopped, then restarted - observations

Simulator at 20 events/s. The lag of the group alerts-notifier was measured with the
kafka_lag_monitor DAG (airflow dags test), threshold 500.

| Time | Total lag | Per partition (0, 1, 2) | DAG alert |
|---|---|---|---|
| 15:45 (notifier running) | 0 | 0, 0, 0 | no |
| about 15:55 | 275 | 93, 103, 79 | no |
| 16:02:46 | 536 | 179, 206, 151 | consumer_lag_high |
| 16:07:26 | 714 | 243, 274, 197 | consumer_lag_high |
| 16:11:16 (30 s after restart) | 0 | 0, 0, 0 | no |

Lag growth: between 16:02:46 and 16:07:26 the lag grew by 178 in 280 s, i.e. 0.64 alert/s,
close to the hypothesis (about 0.6 alert/s, since about 3% of the events raise a point alert).
The stop time was written down late: going back from this rate, the notifier was really
stopped around 15:49, so the outage lasted about 21 minutes instead of 10.

The lag grew on the three partitions, because alerts are keyed by vehicle_id. The monitor
DAG raised consumer_lag_high as soon as the lag passed 500, i.e. after about 14 minutes at
normal traffic. With a 10-minute outage the lag would have stayed under the threshold, as
predicted. This shows the threshold is a trade-off: 500 avoids false alerts on short pauses,
but detects a stopped notifier only after about 14 minutes at 20 events/s.

No alert was lost: they stayed in Kafka. At restart (16:10:47), the notifier resumed from
its last committed offset and read about 700 late alerts, including the two consumer_lag_high
alerts, in less than 30 seconds. The lag went back to 0.
