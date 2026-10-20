# Part D.1 - DAG fleet_daily_pipeline (runs once a day)
#
#   wait_for_files -> check_topics -> quality_job -> choose_path
#        choose_path -> run_report -> publish_report ---------> end
#        choose_path -> publish_quality_alert ----------------> end
#
# The day processed is the logical date {{ ds }} (the day BEFORE the run:
# the run of 2026-10-15 00:00 processes the data of 2026-10-14).

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor

# The repo root, to import config.py (shared constants)
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from config import (ALL_TOPICS, BOOTSTRAP_SERVERS, EVENTS_DIR, QUALITY_DIR, REPORTS_DIR,
                    TOPIC_ALERTS, TOPIC_REPORTS, PLATFORM_KEY, ALERT_DATA_QUALITY_FAILED)

# Command to run a Spark job with the project virtual environment (.venv, which has PySpark),
# not with the Airflow environment (.venv-airflow, which does not)
SPARK_SUBMIT = f"cd {ROOT} && export PYTHONPATH={ROOT} && export PATH={ROOT}/.venv/bin:$PATH && spark-submit"


def files_are_ready(ds):
    """The day is ready when its folder contains at least one Parquet file (CONTRACTS.md, section 5)."""
    folder = EVENTS_DIR / ("event_date=" + ds)
    if not folder.exists():
        return False
    parquet_files = list(folder.glob("**/*.parquet"))
    print(folder, ":", len(parquet_files), "Parquet files")
    return len(parquet_files) > 0


def send_to_kafka(topic, key, value):
    """Publish one JSON message to Kafka with an idempotent producer."""
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
    })
    producer.produce(topic, key=key, value=json.dumps(value))
    not_sent = producer.flush(30)
    if not_sent > 0:
        raise Exception("message not delivered to " + topic)
    print("published to", topic, "with key", key)


with DAG(
    dag_id="fleet_daily_pipeline",
    start_date=datetime(2026, 10, 1),
    schedule="@daily",
    catchup=False,          # do not run all the past days automatically when the DAG is turned on
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
) as dag:

    # 1. Wait for the Parquet files of the day.
    # mode="reschedule": between two checks the sensor gives its worker slot back.
    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=files_are_ready,
        op_kwargs={"ds": "{{ ds }}"},
        mode="reschedule",
        poke_interval=60,          # check every minute
        timeout=6 * 60 * 60,       # give up after 6 hours
    )

    # 2. Check that the six Kafka topics exist (retries with a delay if Kafka is not ready)
    @task(retries=3, retry_delay=timedelta(seconds=30))
    def check_topics():
        from confluent_kafka.admin import AdminClient

        admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
        existing = admin.list_topics(timeout=10).topics
        missing = []
        for topic in ALL_TOPICS:
            if topic not in existing:
                missing.append(topic)
        if len(missing) > 0:
            raise Exception("missing topics: " + str(missing))
        print("the six topics exist")

    # 3. Quality job (Part C.1): writes data/quality/verdict_<ds>.json
    quality_job = BashOperator(
        task_id="quality_job",
        bash_command=SPARK_SUBMIT + " spark_jobs/quality_job.py {{ ds }}",
    )

    # 4. Read the verdict and choose the next task
    @task.branch
    def choose_path(ds=None):
        path = os.path.join(QUALITY_DIR, "verdict_" + ds + ".json")
        with open(path) as f:
            verdict = json.load(f)
        print("verdict:", verdict)
        if verdict["passed"]:
            return "run_report"
        else:
            return "publish_quality_alert"

    # 5a. Quality passed: daily report job (Part C.2) ...
    run_report = BashOperator(
        task_id="run_report",
        bash_command=SPARK_SUBMIT + " spark_jobs/daily_report_job.py {{ ds }}",
    )

    # ... then publish the report to the topic daily_reports (key = report date)
    @task
    def publish_report(ds=None):
        path = os.path.join(REPORTS_DIR, "daily_report_" + ds + ".json")
        with open(path) as f:
            report = json.load(f)
        send_to_kafka(TOPIC_REPORTS, ds, report)

    # 5b. Quality failed: publish a data_quality_failed alert (format of CONTRACTS.md, section 2)
    @task
    def publish_quality_alert(ds=None):
        path = os.path.join(QUALITY_DIR, "verdict_" + ds + ".json")
        with open(path) as f:
            verdict = json.load(f)
        alert = {
            "alert_id": ALERT_DATA_QUALITY_FAILED + ":" + ds,
            "alert_type": ALERT_DATA_QUALITY_FAILED,
            "vehicle_id": None,
            "region": None,
            "event_time": ds + "T00:00:00.000+00:00",
            "alert_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "details": {"report_date": ds, "reasons": verdict["reasons"]},
        }
        send_to_kafka(TOPIC_ALERTS, PLATFORM_KEY, alert)

    # 6. Join the two paths. The default trigger rule (all_success) would SKIP this task,
    # because one of the two paths is always skipped by the branch.
    # none_failed_min_one_success: runs if nothing failed and at least one parent succeeded.
    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # Order of the tasks
    path = choose_path()
    report_published = publish_report()
    alert_published = publish_quality_alert()

    wait_for_files >> check_topics() >> quality_job >> path
    path >> run_report >> report_published >> end
    path >> alert_published >> end
