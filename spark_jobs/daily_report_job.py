# Part C.2 - Daily report job
#
# For one day, per region and per vehicle:
#   number of events, mean speed, max speed, speeding events, harsh-braking events
# and the 5 worst vehicles (most speeding + harsh-braking events).
# The report is written in data/reports/daily_report_<date>.json
# (the Airflow DAG publishes it to the topic daily_reports).
#
# Usage (from the repo root):
#   export PYTHONPATH=$PWD
#   spark-submit spark_jobs/daily_report_job.py 2026-10-14
#   spark-submit spark_jobs/daily_report_job.py 2026-10-14 explain   (shows the partition pruning)

import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import EVENTS_DIR, REPORTS_DIR, SPEED_LIMIT_KMH

date = sys.argv[1]
show_plan = len(sys.argv) > 2 and sys.argv[2] == "explain"

spark = SparkSession.builder.appName("daily_report_job").getOrCreate()

# Read only the requested day (filter on the partition column event_date)
df = spark.read.parquet(str(EVENTS_DIR))
df = df.filter(F.col("event_date") == date)

# Proof of partition pruning: in the plan, the line "PartitionFilters"
# contains event_date = <date>, so the other days are not read.
if show_plan:
    df.explain("formatted")

# New columns: 1 if the event is speeding / harsh braking, else 0
df = df.withColumn("is_speeding", F.when(F.col("speed_kmh") > SPEED_LIMIT_KMH, 1).otherwise(0))
df = df.withColumn("is_harsh_braking", F.when(F.col("harsh_braking") == True, 1).otherwise(0))

# Indicators per region
per_region = df.groupBy("region").agg(
    F.count("*").alias("events"),
    F.round(F.avg("speed_kmh"), 1).alias("mean_speed_kmh"),
    F.max("speed_kmh").alias("max_speed_kmh"),
    F.sum("is_speeding").alias("speeding_events"),
    F.sum("is_harsh_braking").alias("harsh_braking_events"),
).orderBy("region")

# Same indicators per vehicle
per_vehicle = df.groupBy("vehicle_id").agg(
    F.count("*").alias("events"),
    F.round(F.avg("speed_kmh"), 1).alias("mean_speed_kmh"),
    F.max("speed_kmh").alias("max_speed_kmh"),
    F.sum("is_speeding").alias("speeding_events"),
    F.sum("is_harsh_braking").alias("harsh_braking_events"),
).orderBy("vehicle_id")

# The 5 worst vehicles: most incidents, then the highest max speed
worst = per_vehicle.withColumn("incidents", F.col("speeding_events") + F.col("harsh_braking_events"))
worst = worst.orderBy(F.col("incidents").desc(), F.col("max_speed_kmh").desc()).limit(5)

# Bring the results to Python (small tables: 6 regions, 45 vehicles)
region_list = []
for row in per_region.collect():
    region_list.append(row.asDict())

vehicle_list = []
for row in per_vehicle.collect():
    vehicle_list.append(row.asDict())

worst_list = []
for row in worst.collect():
    worst_list.append(row["vehicle_id"])

report = {
    "report_date": date,
    "generated_at": datetime.now(timezone.utc).isoformat(),
    "per_region": region_list,
    "per_vehicle": vehicle_list,
    "worst_vehicles": worst_list,
}

# Write the report (replaced if the job runs again: same result)
os.makedirs(REPORTS_DIR, exist_ok=True)
path = os.path.join(REPORTS_DIR, "daily_report_" + date + ".json")
with open(path, "w") as f:
    json.dump(report, f, indent=2)

print("Report written:", path)
print("5 worst vehicles:", worst_list)
spark.stop()
