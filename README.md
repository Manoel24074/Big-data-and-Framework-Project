# Real-Time Fleet Monitoring Platform

EFREI Paris - Big Data & Distributed Frameworks - Capstone project
Manoel de SOUZA and Solène N'DAH-SEKOU

Kafka (transport) + Spark (streaming and batch) + Airflow (orchestration) for a fleet of 40 delivery vehicles.
Only the Kafka broker runs in Docker (`docker compose up`, as in the provided material). Spark and Airflow run
from two Python virtual environments, as the subject suggests. Message schemas, topics and file formats are in
[`docs/CONTRACTS.md`](docs/CONTRACTS.md); the provided simulator documentation is in `docs/STARTER_README.md`.

The report (PDF, design choices and results of every part) is
[`NDAH-SEKOU_DE-SOUZA_capstone_report.pdf`](NDAH-SEKOU_DE-SOUZA_capstone_report.pdf).

```
producers/       catalog publisher (Part A) and the provided telemetry simulator
consumers/       alerts notifier (Part A)
spark_jobs/      streaming_job.py (Part B); quality_job, daily_report_job, skew_1/2/3 (Part C)
airflow_dags/    fleet_daily_pipeline, kafka_lag_monitor (Part D)
scripts/         topic creation, test alerts
tools/           fake Parquet generator (Part C), counting and latency scripts (Part E)
experiments/     evidence: screenshots and logs for each part
docs/            CONTRACTS.md (interfaces), report sources
config.py        shared constants (topics, paths, thresholds)
```

## 1. Prerequisites (Linux, macOS or Windows with WSL2 + Ubuntu)

* Docker (Docker Desktop with WSL integration enabled for Ubuntu on Windows).
* Java **17** (Spark 3.5 does not work with Java 21 or later).
* Python **3.11** (PySpark 3.5 and Airflow 2.9 do not support 3.12+).
* Clone the repo inside the Linux filesystem (e.g. `~/Big-data-and-Framework-Project`), not under `/mnt/c`.

```bash
sudo apt install -y openjdk-17-jdk-headless
curl -LsSf https://astral.sh/uv/install.sh | sh && source ~/.bashrc   # uv installs Python 3.11 and the venvs
uv python install 3.11
```

## 2. One-time setup (from the repo root)

Project environment (`.venv`, has PySpark; the DAGs call `spark-submit` from it, so it must be at the repo root):
```bash
uv venv -p 3.11 .venv
source .venv/bin/activate && uv pip install -r requirements.txt && deactivate
```
Airflow environment (`.venv-airflow`, separate on purpose):
```bash
uv venv -p 3.11 .venv-airflow
source .venv-airflow/bin/activate
uv pip install "apache-airflow==2.9.3" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.11.txt"
uv pip install confluent-kafka==2.5.0
airflow version    # 2.9.3
deactivate
```

## 3. Start Kafka

```bash
docker compose up -d            # Kafka broker (KRaft) on localhost:9092
sleep 15 && docker ps           # capstone-kafka must be "Up" with 0.0.0.0:9092->9092/tcp
source .venv/bin/activate
python scripts/create_topics.py # creates the six topics
```

## 4. Run the platform (one terminal each, repo root, `source .venv/bin/activate`)

| # | Terminal | Command | What it does |
|---|---|---|---|
| 1 | once | `python producers/publish_catalog.py` | publishes the 40-vehicle catalog (expect `40 delivered, 0 errors`) |
| 2 | notifier | `python consumers/consume_alerts.py --name A` | alerts consumer, group `alerts-notifier`; start a second one with `--name B` to see the rebalance |
| 3 | Spark | `python spark_jobs/streaming_job.py` | 4 streaming queries: DLQ, Q1 (Parquet + point alerts), Q2 (1-min regional KPIs), Q3 (sustained speeding) |
| 4 | simulator | `python producers/produce_vehicle_events.py --rate 20` | telemetry with injected faults (`--hot-vehicle`, `--unknown-vehicles`) |

Start Spark **before** the simulator and wait for `catalog loaded: 40 vehicles`. Stop everything with Ctrl+C.

Check the results (a few minutes after the simulator starts):
```bash
K="docker exec capstone-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092"
$K --topic vehicle_events_dlq --from-beginning --max-messages 5
$K --topic region_kpis_1min   --from-beginning --max-messages 5
$K --topic alerts             --from-beginning --max-messages 5
ls data/events                # Parquet files: event_date=YYYY-MM-DD/batch_id=N/
```
`sustained_speeding` alerts appear after roughly 12 minutes (the simulator's episodes last 6 to 9 minutes).

## 5. Batch jobs (Part C)

Run from the repo root with `.venv` active:
```bash
export PYTHONPATH=$PWD
D=$(date -u +%F)                                  # a day that exists in data/events
spark-submit spark_jobs/quality_job.py $D         # -> data/quality/verdict_$D.json
spark-submit spark_jobs/daily_report_job.py $D    # -> data/reports/daily_report_$D.json
spark-submit spark_jobs/daily_report_job.py $D explain     # shows partition pruning
```
Skew study (C.3): `python tools/generate_fake_events.py 2026-10-15 500000 hot`, then
`spark-submit spark_jobs/skew_1_normal.py 2026-10-15`, then the same with `spark_jobs/skew_2_salting.py` and
`spark_jobs/skew_3_aqe.py` (compare the aggregation stage in the Spark UI, http://localhost:4040; each script keeps
the UI open for 5 minutes).

Without the streaming job, fake days can be generated:
`python tools/generate_fake_events.py 2026-10-14 50000` (good day) and `... 2026-10-13 500` (too small: the quality gate fails).

## 6. Airflow (Part D)

In every Airflow terminal:
```bash
source .venv-airflow/bin/activate
export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/airflow_dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow db migrate                       # once
airflow dags list-import-errors          # "No data found" = no errors
```
Run a whole DAG run in the terminal (this is how Part D was tested; no scheduler needed):
```bash
airflow dags test fleet_daily_pipeline 2026-10-14      # success path (needs a good day in data/events)
airflow dags test fleet_daily_pipeline 2026-10-13      # failure path: data_quality_failed alert
airflow dags test kafka_lag_monitor 2026-10-20         # lag of group alerts-notifier
```
The logical date must be **after** the DAGs' `start_date` (2026-10-01), otherwise nothing runs.
Optional UI: `airflow standalone` (http://localhost:8080, admin password in `~/airflow/standalone_admin_password.txt`) - not tested.

## 7. Experiments and performance study (Part E)

The platform of section 4 must be running. Hypotheses, results and logs are in `experiments/partE/`.
Run the two measurement scripts from the repo root with `.venv` active:
```bash
export PYTHONPATH=$PWD
python tools/count_e1.py            # valid events in Kafka vs Parquet: duplicates, late (> 2 min) and really lost events, duplicated alerts
python tools/measure_latency.py 3   # median, p95 and max of alert_time - event_time for the point alerts of the last 3 minutes
```
How each experiment was run:
* **E1** (streaming job crash): `kill -9` on the Spark process, wait about 10 minutes, restart `streaming_job.py`, then `count_e1.py`.
* **E2** (slow consumer): stop the notifier with Ctrl+C, run `airflow dags test kafka_lag_monitor <date>` every few minutes, restart the notifier.
* **E3** (broker outage): `docker stop capstone-kafka`, wait 60 s, `docker start capstone-kafka`; restart the streaming job if it stopped, then `count_e1.py`.
* **E4** (burst): restart the simulator with `--rate 200`.

The streaming job reads two optional settings at launch (default: 10-second trigger, no limit):
```bash
TRIGGER=2 python spark_jobs/streaming_job.py                              # trigger of Query 1, in seconds
TRIGGER=2 MAX_OFFSETS_PER_TRIGGER=300 python spark_jobs/streaming_job.py  # also limits the messages read per batch
```

## 8. Troubleshooting

* **`Broker may not be available` / cannot connect to 9092**: Docker is not running or the broker is still starting (wait 15 s, `docker ps`).
* **Port 9092 already used** (another Kafka container): `capstone-kafka` shows `9092/tcp` instead of `0.0.0.0:9092->9092/tcp`. Run `docker stop <other>`, then `docker compose down && docker compose up -d`.
* **Spark: `Cannot fetch offset ... data may have been lost`**: the `checkpoints/` folder is older than the data in Kafka (broker wiped or retention expired). Stop Spark, then `rm -rf checkpoints data` and restart. Never use `docker compose down -v` unless you also delete these two folders.
* **`getSubject is not supported`**: Java is too recent. Use Java 17 (`java -version`).
* **DAG task exits with code 127**: `.venv` is missing or has no PySpark (the DAGs run `spark-submit` from it).

## 9. Native Windows (PowerShell) - streaming job and Kafka scripts only

Airflow and the shell snippets above need WSL2/Linux. The Spark streaming job and the Kafka scripts were also run natively on Windows 11:

1. Install **Java 17** and set it in each Spark terminal: `$env:JAVA_HOME = "<path to jdk-17>"; $env:Path = "$env:JAVA_HOME\bin;$env:Path"`.
2. Hadoop native files for Windows (once):
```powershell
mkdir C:\hadoop\bin -Force
$base = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin"
Invoke-WebRequest "$base/winutils.exe" -OutFile C:\hadoop\bin\winutils.exe
Invoke-WebRequest "$base/hadoop.dll"   -OutFile C:\hadoop\bin\hadoop.dll
```
3. `python -m venv .venv; .venv\Scripts\activate; pip install -r requirements.txt`, then the commands of section 3 and 4
   (`python ...`). `streaming_job.py` sets `HADOOP_HOME`, `PATH` and the local hostname itself when it runs on Windows.
4. The batch jobs (section 5) were developed under WSL2; run them there.
