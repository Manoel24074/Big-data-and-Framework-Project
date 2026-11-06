# E2 - alerts notifier stopped for 10 minutes - hypothesis (written 2026-11-06 15:46, before the test)

- While the notifier is stopped, Spark keeps publishing alerts, so the lag of the group
  alerts-notifier grows steadily. About 3% of the events raise a point alert, so at 20 events/s
  that is about 0.6 alert/s, roughly 35 alerts per minute: around 350 after 10 minutes.
- The lag monitor DAG sees this growth at each run. With a threshold of 500, it should NOT
  raise a consumer_lag_high alert within 10 minutes at normal traffic (it would after about
  14 minutes).
- No alert is lost: they stay in Kafka. At restart, the notifier resumes from its last
  committed offset, reads the backlog in a few seconds, and the lag goes back to 0.
