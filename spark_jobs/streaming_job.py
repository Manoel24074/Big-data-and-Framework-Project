"""Part B - one Spark app, four streaming queries.
Done so far: parse/validate/DLQ, dedup, enrichment, Query 1 (per-event)."""
import sys
from functools import reduce
from pathlib import Path
import os
if os.name == "nt":                                    # Windows-only settings
    if os.path.isdir(r"C:\hadoop\bin"):                # winutils.exe / hadoop.dll
        os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
        os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]
    import pyspark
    os.environ["SPARK_HOME"] = os.path.dirname(pyspark.__file__)   # removes the "path not found" noise
    os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"   # PC name contains "_", which Spark rejects
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
os.environ["PYSPARK_PYTHON"] = sys.executable          # workers use the venv's Python
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               BooleanType, LongType)

from config import (BOOTSTRAP_SERVERS, TOPIC_EVENTS, TOPIC_CATALOG, TOPIC_ALERTS, TOPIC_DLQ, TOPIC_KPIS,
                    CHECKPOINT_DLQ, CHECKPOINT_Q1_EVENTS, CHECKPOINT_Q2_KPIS, CHECKPOINT_Q3_SUSTAINED,
                    EVENTS_DIR, EVENT_TIME_FORMAT, MIN_VALID_SPEED_KMH, MAX_VALID_SPEED_KMH,
                    SPEED_LIMIT_KMH, SUSTAINED_MEAN_KMH, SUSTAINED_MIN_EVENTS,
                    DEDUP_WATERMARK, UNKNOWN_REGION,
                    ALERT_POINT_SPEED, ALERT_HARSH_BRAKING, ALERT_SUSTAINED_SPEEDING)

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

# Part E (performance study): two settings can be changed at launch, without editing the code.
#   TRIGGER=2 python spark_jobs/streaming_job.py                     -> Query 1 every 2 seconds
#   MAX_OFFSETS_PER_TRIGGER=300 python spark_jobs/streaming_job.py   -> at most 300 Kafka messages per batch
# Without them, the job behaves as before: Query 1 every 10 seconds, no limit per batch.
TRIGGER_SECONDS = os.environ.get("TRIGGER", "10")
MAX_OFFSETS_PER_TRIGGER = os.environ.get("MAX_OFFSETS_PER_TRIGGER")
TS_OUT = "yyyy-MM-dd'T'HH:mm:ss.SSSxxx"      # e.g. 2026-10-20T10:00:41.028+00:00

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("event_time", StringType()),   # kept as string, parsed explicitly below
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("speed_kmh", DoubleType()),
    StructField("fuel_level_pct", DoubleType()),
    StructField("harsh_braking", BooleanType()),
])
FIELDS = [f.name for f in SCHEMA.fields]

CATALOG_SCHEMA = StructType([
    StructField("vehicle_id", StringType()),
    StructField("plate", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("home_region", StringType()),
    StructField("max_payload_kg", LongType()),
])


def build_spark():
    return (SparkSession.builder.appName("fleet-streaming")
            .master("local[*]")
            .config("spark.jars.packages", KAFKA_PACKAGE)
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            # never change this with an existing checkpoint: stateful queries keep
            # their state split in this many partitions
            .config("spark.sql.shuffle.partitions", "6")
            .getOrCreate())


def read_raw(spark):
    reader = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
              .option("subscribe", TOPIC_EVENTS)
              .option("startingOffsets", "earliest"))
    if MAX_OFFSETS_PER_TRIGGER:   # Part E: limit the number of Kafka messages read per batch
        reader = reader.option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
    return (reader.load()
            .select(F.col("value").cast("string").alias("raw_value"),
                    F.col("partition").alias("kafka_partition"),
                    F.col("offset").alias("kafka_offset")))


def classify(raw):
    """Adds `reason`: NULL = valid, else why invalid. Every row gets exactly one verdict
    (valid + invalid = all rows). The missing-field checks come BEFORE the speed
    comparison, so the comparison never sees a NULL (NULL < 0 is neither true nor false)."""
    df = (raw.select("raw_value", "kafka_partition", "kafka_offset",
                     F.from_json("raw_value", SCHEMA).alias("p"))
             .select("raw_value", "kafka_partition", "kafka_offset", "p.*")
             .withColumn("event_ts", F.to_timestamp("event_time", EVENT_TIME_FORMAT)))

    all_null = reduce(lambda a, b: a & b, [F.col(n).isNull() for n in FIELDS])
    missing = F.coalesce(*[F.when(F.col(n).isNull(), F.lit(f"missing_field:{n}")) for n in FIELDS])

    reason = (F.when(all_null, "invalid_json")
               .when(missing.isNotNull(), missing)
               .when(F.col("event_ts").isNull(), "unparsable_timestamp")
               .when((F.col("speed_kmh") < MIN_VALID_SPEED_KMH) |
                     (F.col("speed_kmh") > MAX_VALID_SPEED_KMH), "speed_out_of_range"))
    return df.withColumn("reason", reason)


def start_dlq(invalid):
    out = invalid.select(
        F.col("vehicle_id").alias("key"),
        F.to_json(F.struct(
            "reason", "raw_value", "kafka_partition", "kafka_offset",
            F.date_format(F.current_timestamp(), TS_OUT).alias("dlq_time"))).alias("value"))
    return (out.writeStream.queryName("dlq").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("topic", TOPIC_DLQ)
            .option("checkpointLocation", str(CHECKPOINT_DLQ))
            .start())


def load_catalog(spark):
    """Snapshot of the catalog taken ONCE at startup (latest record per vehicle).
    Limitation: catalog changes made while the job runs are not seen until restart."""
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
           .option("subscribe", TOPIC_CATALOG)
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest")
           .load()
           .select(F.col("key").cast("string").alias("k"),
                   F.col("value").cast("string").alias("v"), "offset"))
    latest = (raw.withColumn("rn", F.row_number().over(
                  Window.partitionBy("k").orderBy(F.col("offset").desc())))
                 .filter("rn = 1"))
    rows = (latest.select(F.from_json("v", CATALOG_SCHEMA).alias("c"))
                  .select("c.vehicle_id", "c.vehicle_type", "c.home_region")
                  .filter(F.col("vehicle_id").isNotNull())
                  .collect())
    print(f"catalog loaded: {len(rows)} vehicles", flush=True)
    return spark.createDataFrame(rows, "vehicle_id string, vehicle_type string, home_region string")


def dedup_and_enrich(valid, catalog):
    events = (valid.select("event_id", "vehicle_id", F.col("event_ts").alias("event_time"),
                           "latitude", "longitude", "speed_kmh", "fuel_level_pct", "harsh_braking")
                   .withWatermark("event_time", DEDUP_WATERMARK)
                   .dropDuplicatesWithinWatermark(["event_id"]))
    # LEFT join: vehicles missing from the catalog keep their events, region = UNKNOWN
    return (events.join(F.broadcast(catalog), "vehicle_id", "left")
                  .withColumn("region", F.coalesce("home_region", F.lit(UNKNOWN_REGION)))
                  .drop("home_region"))


def alerts_df(df, alert_type):
    return df.select(
        F.col("vehicle_id").alias("key"),
        F.to_json(F.struct(
            F.concat(F.lit(alert_type + ":"), F.col("event_id")).alias("alert_id"),
            F.lit(alert_type).alias("alert_type"),
            "vehicle_id", "region",
            F.date_format("event_time", TS_OUT).alias("event_time"),
            F.date_format(F.current_timestamp(), TS_OUT).alias("alert_time"),
            F.struct("speed_kmh").alias("details"))).alias("value"))


def process_batch(batch_df, batch_id):
    batch_df.persist()
    # (1) Parquet: IDEMPOTENT. A replayed batch has the same batch_id, so dynamic
    # partition overwrite rewrites exactly the same event_date/batch_id folders.
    (batch_df.withColumn("event_date", F.to_date("event_time"))
             .withColumn("batch_id", F.lit(batch_id))
             .write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
             .partitionBy("event_date", "batch_id").parquet(str(EVENTS_DIR)))
    # (2) Alerts: NOT idempotent. If we crash after this write but before Spark commits
    # the batch, the replay publishes the same alerts again (duplicates; alert_id lets
    # a consumer deduplicate).
    point = alerts_df(batch_df.filter(F.col("speed_kmh") > SPEED_LIMIT_KMH), ALERT_POINT_SPEED)
    brake = alerts_df(batch_df.filter(F.col("harsh_braking")), ALERT_HARSH_BRAKING)
    (point.unionByName(brake).write.format("kafka")
          .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
          .option("topic", TOPIC_ALERTS).save())
    batch_df.unpersist()


def start_q1(enriched):
    return (enriched.writeStream.queryName("q1_events")
            .foreachBatch(process_batch)
            .trigger(processingTime=TRIGGER_SECONDS + " seconds")   # Part E: TRIGGER variable
            .option("checkpointLocation", str(CHECKPOINT_Q1_EVENTS))
            .start())

def start_q2(enriched):
    """1-minute tumbling window per region, update mode -> region_kpis_1min."""
    kpis = (enriched.groupBy(F.window("event_time", "1 minute"), "region")
            .agg(F.count("*").alias("events"),
                 F.round(F.avg("speed_kmh"), 1).alias("mean_speed_kmh"),
                 F.max("speed_kmh").alias("max_speed_kmh"),
                 F.sum(F.when(F.col("speed_kmh") > SPEED_LIMIT_KMH, 1).otherwise(0)).alias("speeding_events")))
    out = kpis.select(
        F.col("region").alias("key"),
        F.to_json(F.struct(
            "region",
            F.date_format("window.start", TS_OUT).alias("window_start"),
            F.date_format("window.end", TS_OUT).alias("window_end"),
            "events", "mean_speed_kmh", "max_speed_kmh", "speeding_events")).alias("value"))
    return (out.writeStream.queryName("q2_kpis").outputMode("update").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("topic", TOPIC_KPIS)
            .option("checkpointLocation", str(CHECKPOINT_Q2_KPIS))
            .start())


def start_q3(enriched):
    """5-min windows sliding every minute, per vehicle -> sustained_speeding alert.
    Append mode: each window is emitted once, when the watermark passes its end."""
    agg = (enriched.groupBy(F.window("event_time", "5 minutes", "1 minute"), "vehicle_id")
           .agg(F.count("*").alias("n_events"),
                F.avg("speed_kmh").alias("mean_speed_kmh"),
                F.max("region").alias("region"))
           .filter((F.col("n_events") >= SUSTAINED_MIN_EVENTS) &
                   (F.col("mean_speed_kmh") > SUSTAINED_MEAN_KMH)))
    out = agg.select(
        F.col("vehicle_id").alias("key"),
        F.to_json(F.struct(
            F.concat(F.lit(ALERT_SUSTAINED_SPEEDING + ":"), F.col("vehicle_id"), F.lit(":"),
                     F.date_format("window.end", TS_OUT)).alias("alert_id"),
            F.lit(ALERT_SUSTAINED_SPEEDING).alias("alert_type"),
            "vehicle_id", "region",
            F.date_format("window.end", TS_OUT).alias("event_time"),
            F.date_format(F.current_timestamp(), TS_OUT).alias("alert_time"),
            F.struct(F.date_format("window.start", TS_OUT).alias("window_start"),
                     F.date_format("window.end", TS_OUT).alias("window_end"),
                     F.round("mean_speed_kmh", 1).alias("mean_speed_kmh"),
                     "n_events").alias("details"))).alias("value"))
    return (out.writeStream.queryName("q3_sustained").outputMode("append").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("topic", TOPIC_ALERTS)
            .option("checkpointLocation", str(CHECKPOINT_Q3_SUSTAINED))
            .start())

def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    print(f"settings: Query 1 trigger = {TRIGGER_SECONDS} s, "
          f"maxOffsetsPerTrigger = {MAX_OFFSETS_PER_TRIGGER or 'none'}", flush=True)

    parsed = classify(read_raw(spark))
    valid = parsed.filter(F.col("reason").isNull())
    invalid = parsed.filter(F.col("reason").isNotNull())
    enriched = dedup_and_enrich(valid, load_catalog(spark))

    start_dlq(invalid)
    start_q1(enriched)
    start_q2(enriched)
    start_q3(enriched)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()