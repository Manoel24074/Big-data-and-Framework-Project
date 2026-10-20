"""
Shared constants for the whole project (Kafka, Spark, Airflow).

Usage: run everything from the repo root with PYTHONPATH set to the repo root
(the README exports it), then `from config import BOOTSTRAP_SERVERS, ...`.
Any change to this file goes through a PR reviewed by both students.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent

# ---------------------------------------------------------------- Kafka
BOOTSTRAP_SERVERS = "localhost:9092"

TOPIC_EVENTS = "vehicle_events"
TOPIC_CATALOG = "fleet_catalog"
TOPIC_ALERTS = "alerts"
TOPIC_KPIS = "region_kpis_1min"
TOPIC_DLQ = "vehicle_events_dlq"
TOPIC_REPORTS = "daily_reports"
ALL_TOPICS = [TOPIC_EVENTS, TOPIC_CATALOG, TOPIC_ALERTS, TOPIC_KPIS, TOPIC_DLQ, TOPIC_REPORTS]

ALERTS_GROUP = "alerts-notifier"

# Key used on `alerts` for alerts that do not concern one vehicle
PLATFORM_KEY = "platform"

# ---------------------------------------------------------------- Alert types
ALERT_POINT_SPEED = "point_speed"
ALERT_HARSH_BRAKING = "harsh_braking"
ALERT_SUSTAINED_SPEEDING = "sustained_speeding"
ALERT_DATA_QUALITY_FAILED = "data_quality_failed"
ALERT_CONSUMER_LAG_HIGH = "consumer_lag_high"

# ---------------------------------------------------------------- Paths (git-ignored)
DATA_DIR = ROOT / "data"
EVENTS_DIR = DATA_DIR / "events"          # event_date=YYYY-MM-DD/batch_id=N/part-*.parquet
QUALITY_DIR = DATA_DIR / "quality"        # verdict_YYYY-MM-DD.json
REPORTS_DIR = DATA_DIR / "reports"        # daily_report_YYYY-MM-DD.json
CHECKPOINT_DIR = ROOT / "checkpoints"     # one sub-directory per streaming query

CHECKPOINT_DLQ = CHECKPOINT_DIR / "dlq"
CHECKPOINT_Q1_EVENTS = CHECKPOINT_DIR / "q1_events"
CHECKPOINT_Q2_KPIS = CHECKPOINT_DIR / "q2_kpis"
CHECKPOINT_Q3_SUSTAINED = CHECKPOINT_DIR / "q3_sustained"

# ---------------------------------------------------------------- Business rules
EVENT_TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"   # Spark pattern, e.g. 2026-10-13T09:16:00.123+00:00
MIN_VALID_SPEED_KMH = 0
MAX_VALID_SPEED_KMH = 250
SPEED_LIMIT_KMH = 120            # point alert + "speeding event" when speed_kmh > this
SUSTAINED_MEAN_KMH = 100         # sustained_speeding when window mean speed > this ...
SUSTAINED_MIN_EVENTS = 5         # ... over at least this many events
DEDUP_WATERMARK = "2 minutes"
UNKNOWN_REGION = "UNKNOWN"

# ---------------------------------------------------------------- Quality gate / lag monitor
# PROVISIONAL values: Part C.1 and D.2 owner must justify (or change) them in the report.
QUALITY_MIN_ROWS = 1000
QUALITY_MAX_DUPLICATE_PCT = 0.5
QUALITY_MAX_UNKNOWN_PCT = 5.0
LAG_THRESHOLD = 500              # total messages behind, group alerts-notifier
