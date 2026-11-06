# E4 - burst at 10x the normal rate, and performance study - hypothesis (written 2026-11-06 17:02, before the test)

E4 (200 events/s instead of 20):
- Kafka and the simulator should handle 200 events/s easily (a single broker can take
  thousands of small messages per second, and the producer batches them).
- The bottleneck should be the Spark streaming job: four queries read Kafka separately and
  run on one machine (local[*]). With 10 times more data, each micro-batch takes longer.
  If a batch takes longer than its trigger interval, batches start late and the end-to-end
  latency grows.
- The notifier should keep up: at 200 events/s there are only about 6 alerts/s.

Performance study (input 200 events/s), two parameters:
- Trigger interval of Query 1 (10 s vs 2 s): with 2 s, alerts are published sooner, so the
  latency should drop from about 5-10 s to about 1-3 s, at the cost of more, smaller batches.
- maxOffsetsPerTrigger (none vs 300): with a limit of 300 messages per batch and a 2 s
  trigger, Spark reads at most about 150 events/s, less than the 200 that arrive. A backlog
  should build up and the latency should keep growing.
