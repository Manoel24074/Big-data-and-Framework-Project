# Part C.3 - Skew, step 3: Adaptive Query Execution (AQE) alone, without salting
#
# Same aggregation as step 1, but with AQE turned ON (and its skew options).
# AQE re-plans the query at runtime using the real sizes of the partitions.
# We compare the task times with step 1 and step 2.
#
# Usage (from the repo root):
#   export PYTHONPATH=$PWD
#   spark-submit spark_jobs/skew_3_aqe.py 2026-10-15

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import EVENTS_DIR

date = sys.argv[1]
NB_PARTITIONS = 20

spark = (SparkSession.builder.appName("skew_3_aqe")
         .config("spark.sql.adaptive.enabled", "true")                    # AQE on
         .config("spark.sql.adaptive.skewJoin.enabled", "true")           # split skewed partitions (joins)
         .config("spark.sql.adaptive.coalescePartitions.enabled", "true") # merge small partitions
         .config("spark.sql.shuffle.partitions", NB_PARTITIONS)   # same number of tasks in every test
         .getOrCreate())

df = spark.read.parquet(str(EVENTS_DIR))
df = df.filter(F.col("event_date") == date)

# Same partitioning as step 1 (like in Kafka)
df = df.repartition(NB_PARTITIONS, "vehicle_id")

start = time.time()

result = df.groupBy("vehicle_id").agg(
    F.count("*").alias("events"),
    F.avg("speed_kmh").alias("mean_speed_kmh"),
    F.max("speed_kmh").alias("max_speed_kmh"),
)
rows = result.collect()

print("Aggregation with AQE:", len(rows), "vehicles in", round(time.time() - start, 1), "seconds")

# Keep the application alive 5 minutes to look at the Spark UI (Ctrl+C to stop before)
print("Spark UI: http://localhost:4040 (open for 5 minutes, Ctrl+C to stop)")
time.sleep(300)
spark.stop()
