# E1 - kill -9 of the streaming job - hypothesis (written 2026-11-06 14:53, before the test)

- Parquet files: no lost events and no duplicates. Spark keeps its Kafka offsets in the
  checkpoint and replays the last unfinished micro-batch. The replayed batch has the same
  batch_id, and the dynamic overwrite rewrites the same folders, so the write is idempotent.
- Point alerts: no loss, but possible duplicates. If the job dies after publishing a batch's
  alerts but before Spark commits the batch, the replay publishes them again
  (at-least-once). The alert_id stays the same, so duplicates can be detected.
- Regional KPIs and sustained-speeding windows: their state is restored from the checkpoint,
  so nothing is lost. Some KPI updates may be published twice (update mode), which is harmless.
- Late events (3 to 6 minutes late) are dropped by the 2-minute watermark, crash or not.
