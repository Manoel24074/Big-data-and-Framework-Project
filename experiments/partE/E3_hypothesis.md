# E3 - Kafka broker stopped for 1 minute - hypothesis (written 2026-11-06 16:17, before the test)

- Simulator (producer): it cannot send, so messages pile up in its local queue
  (librdkafka buffer) and it retries. Since the outage (60 s) is shorter than the delivery
  timeout (message.timeout.ms / delivery.timeout.ms, 300 s by default), no message should be
  lost: they are all sent when the broker comes back. If the local queue fills up, produce()
  raises BufferError and the simulator waits (poll) before trying again.
- Spark: the Kafka source cannot fetch, so the micro-batches fail or wait and Spark logs
  connection errors. It does not lose data, because its offsets are in the checkpoint. The
  question is whether the query survives the outage or stops with an error after its retries.
- Notifier: poll() returns nothing and the client logs connection errors, then it reconnects
  by itself and continues from its committed offset, with no loss.
- Main settings: delivery.timeout.ms / message.timeout.ms, retries and retry.backoff.ms,
  queue.buffering.max.messages on the producer; reconnect.backoff.ms and session.timeout.ms
  on the consumer; the Kafka source options of Spark (e.g. kafkaConsumer.pollTimeoutMs).
