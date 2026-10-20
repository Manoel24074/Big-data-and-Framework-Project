# Part C.3 - Skew, step 1: normal aggregation (shows the problem)
#
# In Kafka, vehicle_events is keyed by vehicle_id: all the events of one vehicle
# are in the same partition. We reproduce this with repartition("vehicle_id").
# With --hot-vehicle, V0001 sends 40% of the traffic, so ONE task gets 40% of the rows
# while the other tasks get very little: this is the skew.
#
# AQE is turned OFF here, to see the skew alone.
#
# Usage (from the repo root):
#   export PYTHONPATH=$PWD
#   python tools/generate_fake_events.py 2026-10-15 1000000 hot
#   spark-submit spark_jobs/skew_1_normal.py 2026-10-15
# Then open the Spark UI: http://localhost:4040 -> Stages -> the aggregation stage
# -> "Summary Metrics" (Duration and Shuffle Read: compare Median and Max)

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import EVENTS_DIR

date = sys.argv[1]
NB_PARTITIONS = 20

spark = (SparkSession.builder.appName("skew_1_normal")
         .config("spark.sql.adaptive.enabled", "false")   # no AQE
         .config("spark.sql.shuffle.partitions", NB_PARTITIONS)   # same number of tasks in every test
         .getOrCreate())

df = spark.read.parquet(str(EVENTS_DIR))
df = df.filter(F.col("event_date") == date)

# All the events of one vehicle go to the same partition (like in Kafka)
df = df.repartition(NB_PARTITIONS, "vehicle_id")

start = time.time()

# Aggregation per vehicle
result = df.groupBy("vehicle_id").agg(
    F.count("*").alias("events"),
    F.avg("speed_kmh").alias("mean_speed_kmh"),
    F.max("speed_kmh").alias("max_speed_kmh"),
)
rows = result.collect()

print("Normal aggregation:", len(rows), "vehicles in", round(time.time() - start, 1), "seconds")

# Keep the application alive 5 minutes to look at the Spark UI (Ctrl+C to stop before)
print("Spark UI: http://localhost:4040 (open for 5 minutes, Ctrl+C to stop)")
time.sleep(300)
spark.stop()
