# Part C.3 - Skew, step 2: salting (two-stage aggregation)
#
# Idea: add a random number "salt" (0 to 7) to every row.
# The pair (vehicle_id, salt) is used as the key, so the rows of V0001
# are split into 8 groups that go to different tasks.
#   Stage 1: aggregate per (vehicle_id, salt)  -> partial results
#   Stage 2: aggregate the partial results per vehicle_id -> final result
# The mean cannot be averaged twice, so we keep the sum and the count
# in stage 1 and divide at the end.
#
# AQE is turned OFF here, to see the effect of salting alone.
#
# Usage (from the repo root):
#   export PYTHONPATH=$PWD
#   spark-submit spark_jobs/skew_2_salting.py 2026-10-15

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import EVENTS_DIR

date = sys.argv[1]
NB_PARTITIONS = 20
NB_SALTS = 8

spark = (SparkSession.builder.appName("skew_2_salting")
         .config("spark.sql.adaptive.enabled", "false")   # no AQE
         .config("spark.sql.shuffle.partitions", NB_PARTITIONS)   # same number of tasks in every test
         .getOrCreate())

df = spark.read.parquet(str(EVENTS_DIR))
df = df.filter(F.col("event_date") == date)

# Add the salt: a random integer between 0 and NB_SALTS - 1
df = df.withColumn("salt", (F.rand(42) * NB_SALTS).cast("int"))

# Same partitioning as before, but on (vehicle_id, salt):
# the rows of V0001 are now spread over several partitions
df = df.repartition(NB_PARTITIONS, "vehicle_id", "salt")

start = time.time()

# Stage 1: partial aggregation per (vehicle_id, salt)
partial = df.groupBy("vehicle_id", "salt").agg(
    F.count("*").alias("events"),
    F.sum("speed_kmh").alias("sum_speed"),
    F.max("speed_kmh").alias("max_speed"),
)

# Stage 2: final aggregation per vehicle_id
result = partial.groupBy("vehicle_id").agg(
    F.sum("events").alias("events"),
    (F.sum("sum_speed") / F.sum("events")).alias("mean_speed_kmh"),
    F.max("max_speed").alias("max_speed_kmh"),
)
rows = result.collect()

print("Salted aggregation:", len(rows), "vehicles in", round(time.time() - start, 1), "seconds")

# Keep the application alive 5 minutes to look at the Spark UI (Ctrl+C to stop before)
print("Spark UI: http://localhost:4040 (open for 5 minutes, Ctrl+C to stop)")
time.sleep(300)
spark.stop()
