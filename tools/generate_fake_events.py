# Test tool: creates FAKE Parquet files with the same format as the streaming job.
# It lets us test the batch jobs before the real streaming job is ready.
#
# Usage:
#   python tools/generate_fake_events.py 2026-10-14 50000
#   python tools/generate_fake_events.py 2026-10-14 500000 hot    (V0001 sends 40% of the traffic)

import os
import random
import shutil
import sys
from datetime import datetime, timedelta

import pandas as pd

# Read the arguments
date = sys.argv[1]
nb_rows = int(sys.argv[2])
hot_vehicle = len(sys.argv) > 3 and sys.argv[3] == "hot"

# Rates of "bad" data (change them to test the quality job)
DUPLICATE_RATE = 0.002   # 0.2% duplicated event_id
UNKNOWN_RATE = 0.01      # 1% of vehicles not in the catalog

regions = ["Paris", "Lyon", "Marseille", "Lille", "Toulouse"]
types = ["van", "truck", "refrigerated_truck", "motorbike"]

# Fake catalog: 40 vehicles, the region and type depend on the number
vehicles = []
catalog = {}
for i in range(1, 41):
    vehicle_id = "V" + str(i).zfill(4)
    vehicles.append(vehicle_id)
    catalog[vehicle_id] = (regions[(i - 1) % 5], types[i % 4])

unknown_vehicles = ["V0041", "V0042", "V0043", "V0044", "V0045"]

start_of_day = datetime.strptime(date, "%Y-%m-%d")
random.seed(42)

rows = []
for i in range(nb_rows):
    # Choose the vehicle
    if hot_vehicle and random.random() < 0.4:
        vehicle_id = "V0001"
    elif random.random() < UNKNOWN_RATE:
        vehicle_id = random.choice(unknown_vehicles)
    else:
        vehicle_id = random.choice(vehicles)

    # Region and type from the catalog (UNKNOWN and None if not in the catalog)
    if vehicle_id in catalog:
        region = catalog[vehicle_id][0]
        vehicle_type = catalog[vehicle_id][1]
    else:
        region = "UNKNOWN"
        vehicle_type = None

    # Normal speed, and sometimes above 120 km/h
    speed = random.uniform(10, 95)
    if random.random() < 0.015:
        speed = random.uniform(121, 160)

    rows.append({
        "event_id": vehicle_id + "-fake-" + str(i),
        "vehicle_id": vehicle_id,
        "event_time": start_of_day + timedelta(seconds=random.uniform(0, 86399)),
        "latitude": round(random.uniform(42, 51), 5),
        "longitude": round(random.uniform(-4, 8), 5),
        "speed_kmh": round(speed, 1),
        "fuel_level_pct": round(random.uniform(5, 100), 1),
        "harsh_braking": random.random() < 0.015,
        "region": region,
        "vehicle_type": vehicle_type,
        "event_date": date,
        "batch_id": i % 10,
    })

# Add some duplicates (the same row twice)
nb_duplicates = int(nb_rows * DUPLICATE_RATE)
for i in range(nb_duplicates):
    rows.append(random.choice(rows))

df = pd.DataFrame(rows)

# Delete the old files of this day, so running the script twice gives the same result
shutil.rmtree("data/events/event_date=" + date, ignore_errors=True)

# Write the Parquet files, one folder per event_date and batch_id
# (timestamps in microseconds, because Spark cannot read nanoseconds)
df.to_parquet("data/events", partition_cols=["event_date", "batch_id"], index=False,
              coerce_timestamps="us", allow_truncated_timestamps=True)

print("Written:", len(df), "rows, including", nb_duplicates, "duplicates")
