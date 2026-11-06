# E1 - kill -9 of the streaming job - observations

Setup: clean start (empty Kafka, no checkpoints), simulator at 20 events/s.
The streaming job was killed with kill -9 at 15:00:38 and restarted about 10 minutes later.
At restart, Spark reloaded the state of the stateful queries from the checkpoint
("Reading snapshot file and delta files", state version 227).

| | Before the crash | After the crash and restart |
|---|---|---|
| Valid distinct events sent to Kafka | 11,325 | 39,500 |
| Rows in Parquet | 10,917 | 38,924 |
| Duplicated rows in Parquet | 0 | 0 |
| Missing, late > 2 min (watermark) | 216 | 576 |
| Missing, really lost | 192 (not processed yet) | 0 |
| Duplicated alerts | 0 | 0 |

Intact: all valid events. 38,924 + 576 = 39,500, so nothing was lost.
Duplicated: nothing in the Parquet files (idempotent write by batch_id). No duplicated alert
in this run: the kill landed between two micro-batches. Duplicates are still possible if the
job dies after publishing a batch's alerts and before Spark commits the batch.
Lost: nothing because of the crash. The only missing events are the late ones (3 to 6 minutes
late) dropped by the 2-minute watermark: 576 of 39,500 (1.5%).
