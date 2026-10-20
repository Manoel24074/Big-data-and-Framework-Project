"""Part B - one Spark app, four streaming queries. Step 1: parse, validate, DLQ."""
import sys
from functools import reduce
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

from config import (BOOTSTRAP_SERVERS, TOPIC_EVENTS, TOPIC_DLQ, CHECKPOINT_DLQ,
                    EVENT_TIME_FORMAT, MIN_VALID_SPEED_KMH, MAX_VALID_SPEED_KMH)

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"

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


def build_spark():
    return (SparkSession.builder.appName("fleet-streaming")
            .master("local[*]")
            .config("spark.jars.packages", KAFKA_PACKAGE)
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
            .getOrCreate())


def read_raw(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("subscribe", TOPIC_EVENTS)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.col("value").cast("string").alias("raw_value"),
                    F.col("partition").alias("kafka_partition"),
                    F.col("offset").alias("kafka_offset")))


def classify(raw):
    """Adds a `reason` column: NULL = valid, otherwise why the message is invalid.
    Every row gets exactly one verdict, so valid + invalid = all rows (no loss).
    NULL trap: a comparison with NULL is neither true nor false, so a plain
    filter(speed >= 0 AND speed <= 250) would silently drop rows with a missing speed.
    Here the missing-field checks come BEFORE the speed comparison, so the
    comparison never sees a NULL."""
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
        F.col("vehicle_id").alias("key"),   # NULL key when the id could not be read
        F.to_json(F.struct(
            "reason", "raw_value", "kafka_partition", "kafka_offset",
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("dlq_time")
        )).alias("value"))
    return (out.writeStream.queryName("dlq").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
            .option("topic", TOPIC_DLQ)
            .option("checkpointLocation", str(CHECKPOINT_DLQ))
            .start())


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    parsed = classify(read_raw(spark))
    valid = parsed.filter(F.col("reason").isNull())        # used by the next steps
    invalid = parsed.filter(F.col("reason").isNotNull())

    start_dlq(invalid)
    # next steps: dedup -> enrichment -> Q1, Q2, Q3 (all built from `valid`)

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()