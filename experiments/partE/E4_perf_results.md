# E4 (burst at 10x) and performance study - observations

Latency = alert_time - event_time of the point alerts (tools/measure_latency.py).
Batch duration, rows per batch and process rate come from the Spark UI (Structured Streaming,
query q1_events). The notifier and Kafka stayed up during all tests.

| Test | Input rate | Query 1 trigger | maxOffsetsPerTrigger | Rows per batch | Batch duration | Process rate | Median latency | p95 latency |
|---|---|---|---|---|---|---|---|---|
| A | 20 /s | 10 s | none | ~200 | ~4.0-4.5 s | ~40-50 rows/s | 8.2 s | 12.8 s |
| B | 200 /s | 10 s | none | ~2,000 | ~4.0 s | ~400-550 rows/s | 8.5 s | 13.0 s |
| C | 200 /s | 2 s | none | ~800-1,200 | ~4.0-5.5 s | ~200 rows/s | 5.9 s | 8.5 s |
| D | 200 /s | 2 s | 300 | 300 | ~4.0 s | ~60-85 rows/s | 104 s | 142 s |

E4 - where is the bottleneck? Going from 20 to 200 events/s (test A to test B) did not
increase the latency (8.2 s to 8.5 s), and the notifier kept up (lag 0 at 200 events/s once it
was running). Kafka and the simulator had no problem. The surprise is that a batch takes about
4 s whatever its size: about 200 rows or about 2,000 rows. The Spark UI shows that almost all of
it is the addBatch step (about 4.4 s), i.e. the foreachBatch of Query 1 that writes the Parquet
files and then publishes the alerts to Kafka; WAL commit, offset commit and query planning take
only 0.1 to 0.2 s each. So the bottleneck is the fixed cost of this write step, not the volume.
At 200 events/s Spark still has a margin of about 2.5 times (it processes about 500 rows/s
during a batch). The only other effect of the burst is the state of the deduplication, which
grows from about 2 MB to about 23 MB because it keeps 10 times more event_ids for 2 minutes.
What we would change first: make the write step cheaper (for example write the Parquet files
less often, or run the alert publication as a separate query instead of inside the same
foreachBatch), and give Spark more cores.

Performance study:
- Trigger interval (B vs C): 2 s instead of 10 s lowers the median latency from 8.5 s to 5.9 s,
  but not to 1-3 s as expected, because a batch already takes about 4 s: the 2 s trigger cannot
  be held and batches run back to back. The latency cannot go below the batch duration.
- maxOffsetsPerTrigger (C vs D): with a limit of 300 messages per batch, Spark reads only
  about 60-85 events/s while 200 arrive. The backlog grows (the watermark gap goes from 150 s to
  300 s in 4 minutes) and the latency explodes (median 104 s) and keeps growing. This setting is
  useful to protect Spark from huge batches after a restart (like the 13-minute backlog of E3),
  but it must stay above the input rate.

Recommended configuration: trigger of about 2 to 5 s and no maxOffsetsPerTrigger in normal
operation, or a limit well above the peak rate (for example 1,000 to 2,000 messages per batch
with a 2 s trigger), so that the job is protected after a restart and still keeps up with a
10x burst. To go lower than about 4 s of latency, the cost of the write step must be reduced.
