# Part C.1 - Quality job
#
# For one day, we count:
#   - the number of rows
#   - the number of duplicated event_id
#   - the percentage of rows with region UNKNOWN
# Then we compare with the thresholds of config.py and write a JSON verdict.
#
# Usage (from the repo root):
#   export PYTHONPATH=$PWD
#   spark-submit spark_jobs/quality_job.py 2026-10-14

import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config import (EVENTS_DIR, QUALITY_DIR, QUALITY_MIN_ROWS,
                    QUALITY_MAX_DUPLICATE_PCT, QUALITY_MAX_UNKNOWN_PCT)

date = sys.argv[1]

spark = SparkSession.builder.appName("quality_job").getOrCreate()

# Read only the requested day.
# event_date is a partition column, so Spark only opens the folder of this day.
df = spark.read.parquet(str(EVENTS_DIR))
df = df.filter(F.col("event_date") == date)

# 1. Number of rows
nb_rows = df.count()

# 2. Duplicated event_id = total rows - distinct event_id
nb_distinct = df.select("event_id").distinct().count()
nb_duplicates = nb_rows - nb_distinct

# 3. Rows with region UNKNOWN
nb_unknown = df.filter(F.col("region") == "UNKNOWN").count()

# Percentages (if the day is empty, we put 0 to avoid a division by zero)
if nb_rows > 0:
    duplicate_pct = 100 * nb_duplicates / nb_rows
    unknown_pct = 100 * nb_unknown / nb_rows
else:
    duplicate_pct = 0
    unknown_pct = 0

# Compare with the thresholds and keep the reason of each failure
reasons = []
if nb_rows < QUALITY_MIN_ROWS:
    reasons.append("rows " + str(nb_rows) + " < " + str(QUALITY_MIN_ROWS))
if duplicate_pct > QUALITY_MAX_DUPLICATE_PCT:
    reasons.append("duplicate_pct " + str(round(duplicate_pct, 2)) + " > " + str(QUALITY_MAX_DUPLICATE_PCT))
if unknown_pct > QUALITY_MAX_UNKNOWN_PCT:
    reasons.append("unknown_region_pct " + str(round(unknown_pct, 2)) + " > " + str(QUALITY_MAX_UNKNOWN_PCT))

# The day passes only if there is no reason to fail
verdict = {
    "date": date,
    "passed": len(reasons) == 0,
    "rows": nb_rows,
    "duplicated_event_ids": nb_duplicates,
    "unknown_region_pct": round(unknown_pct, 2),
    "thresholds": {
        "min_rows": QUALITY_MIN_ROWS,
        "max_duplicate_pct": QUALITY_MAX_DUPLICATE_PCT,
        "max_unknown_pct": QUALITY_MAX_UNKNOWN_PCT,
    },
    "reasons": reasons,
    "generated_at": datetime.now(timezone.utc).isoformat(),
}

# Write the verdict in data/quality/verdict_<date>.json
# (if the job runs again, the file is replaced: same result)
os.makedirs(QUALITY_DIR, exist_ok=True)
path = os.path.join(QUALITY_DIR, "verdict_" + date + ".json")
with open(path, "w") as f:
    json.dump(verdict, f, indent=2)

print(json.dumps(verdict, indent=2))
spark.stop()
