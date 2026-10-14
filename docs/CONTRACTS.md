# Contracts between the two halves of the project

Purpose: Manoel (Kafka + Spark streaming) and Solène (Spark batch + Airflow) work in parallel.
Everything below is the interface between our code. **Changing a contract = a PR that both of us approve.**
Constants live in `config.py` (repo root). Run everything from the repo root with `export PYTHONPATH=$PWD`.

## 0. Conventions

- All timestamps: ISO 8601, **UTC**, millisecond precision, explicit offset (`2026-10-13T09:16:00.123+00:00`).
- All Kafka values: UTF-8 JSON. `event_date` = the **UTC date of `event_time`**. Airflow logical date `ds` = `event_date`.
- Bootstrap server: `localhost:9092` (single broker, replication factor 1 -> limits to discuss in the report).

## 1. Topics and keys

| Topic | Partitions | Key | Value | Written by |
|---|---|---|---|---|
| `vehicle_events` | 6 | `vehicle_id` | raw telemetry (provided simulator) | simulator |
| `fleet_catalog` | 3, compacted | `vehicle_id` | catalog record | catalog publisher |
| `alerts` | 3 | `vehicle_id`, or `platform` for non-vehicle alerts | alert (section 2) | Spark Q1/Q3, Airflow |
| `region_kpis_1min` | 3 | `region` | KPI record (section 3) | Spark Q2 |
| `vehicle_events_dlq` | 3 | `vehicle_id` if known, else null | DLQ record (section 4) | Spark |
| `daily_reports` | 1 | `report_date` | report (section 6) | Airflow |

Consumer group of the notifier: `alerts-notifier`.

## 2. Alert (topic `alerts`)

```json
{
  "alert_id": "point_speed:V0007-1a2b3c4d-1532",
  "alert_type": "point_speed",
  "vehicle_id": "V0007",
  "region": "Lyon",
  "event_time": "2026-10-13T09:16:00.123+00:00",
  "alert_time": "2026-10-13T09:16:01.457+00:00",
  "details": { "speed_kmh": 143.2 }
}
```

- `alert_type` is one of: `point_speed`, `harsh_braking`, `sustained_speeding`, `data_quality_failed`, `consumer_lag_high`.
- `event_time`: time of the triggering event, or window end for `sustained_speeding`, or the report date at 00:00 UTC for `data_quality_failed`; null for `consumer_lag_high`.
- `alert_time`: set when the alert is **published** (`current_timestamp()` in Spark). Latency = `alert_time - event_time` (performance study).
- `vehicle_id` / `region`: null for `data_quality_failed` and `consumer_lag_high`.
- `alert_id` is deterministic, so a consumer can deduplicate replays:
  - `point_speed:<event_id>`, `harsh_braking:<event_id>`
  - `sustained_speeding:<vehicle_id>:<window_end>`
  - `data_quality_failed:<report_date>`
  - `consumer_lag_high:<group>:<alert_time>`

`details` per type:

| Type | `details` |
|---|---|
| `point_speed` | `speed_kmh` |
| `harsh_braking` | `speed_kmh` |
| `sustained_speeding` | `window_start`, `window_end`, `mean_speed_kmh`, `n_events` |
| `data_quality_failed` | `report_date`, `reasons` (list of strings) |
| `consumer_lag_high` | `group`, `total_lag`, `lag_per_partition` (`{"0": 12, "1": 0, "2": 530}`), `threshold` |

## 3. Regional KPI (topic `region_kpis_1min`, update mode)

```json
{ "region": "Lyon", "window_start": "2026-10-13T09:16:00.000+00:00", "window_end": "2026-10-13T09:17:00.000+00:00",
  "events": 118, "mean_speed_kmh": 52.4, "max_speed_kmh": 143.2, "speeding_events": 3 }
```

Update mode: the same window can be published several times; the latest message wins. `speeding_events` = events with `speed_kmh > SPEED_LIMIT_KMH`.

## 4. Dead-letter record (topic `vehicle_events_dlq`)

```json
{ "reason": "speed_out_of_range", "raw_value": "<original message as received>", "kafka_partition": 2, "kafka_offset": 18231, "dlq_time": "..." }
```

`reason` is one of: `invalid_json`, `missing_field:<name>`, `unparsable_timestamp`, `speed_out_of_range`.

## 5. Parquet hand-off (written by streaming Q1, read by batch jobs)

Path: `data/events/event_date=YYYY-MM-DD/batch_id=N/part-*.parquet` (one row per **valid, deduplicated, enriched** event).

| Column | Type | Note |
|---|---|---|
| `event_id` | string | |
| `vehicle_id` | string | |
| `event_time` | timestamp | UTC |
| `latitude`, `longitude` | double | |
| `speed_kmh`, `fuel_level_pct` | double | |
| `harsh_braking` | boolean | |
| `region` | string | catalog `home_region`, or `UNKNOWN` |
| `vehicle_type` | string | null when region is `UNKNOWN` |
| `event_date`, `batch_id` | partition columns | |

**Sensor rule:** the day `D` is "ready" when `data/events/event_date=D/` exists and contains at least one `*.parquet` file.

## 6. Batch outputs (written by Solène's jobs)

- Quality verdict: `data/quality/verdict_<date>.json`

```json
{ "date": "2026-10-13", "passed": false, "rows": 91234, "duplicated_event_ids": 12, "unknown_region_pct": 7.4,
  "thresholds": { "min_rows": 100, "max_duplicate_pct": 0.5, "max_unknown_pct": 5.0 },
  "reasons": ["unknown_region_pct 7.4 > 5.0"], "generated_at": "..." }
```

- Daily report: `data/reports/daily_report_<date>.json`, also published to `daily_reports`:

```json
{ "report_date": "2026-10-13", "generated_at": "...",
  "per_region":  [ { "region": "Lyon", "events": 0, "mean_speed_kmh": 0.0, "max_speed_kmh": 0.0, "speeding_events": 0, "harsh_braking_events": 0 } ],
  "per_vehicle": [ { "vehicle_id": "V0001", "events": 0, "mean_speed_kmh": 0.0, "max_speed_kmh": 0.0, "speeding_events": 0, "harsh_braking_events": 0 } ],
  "worst_vehicles": [ "V0007", "V0001", "V0033", "V0012", "V0040" ] }
```

## 7. Decisions to confirm together (proposals, not yet agreed)

1. An event that is both speeding and harsh braking raises **two** alerts (one per type).
2. "Speeding event" = `speed_kmh > 120`, in KPIs, quality, and report alike.
3. "Five worst vehicles" = highest `speeding_events + harsh_braking_events`; ties broken by `max_speed_kmh`.
4. The sliding window can flag the same episode in several consecutive windows -> one `sustained_speeding` alert per (vehicle, window); `alert_id` lets a consumer deduplicate.
5. Quality thresholds and `LAG_THRESHOLD` in `config.py` are provisional until the owner justifies them.

## 8. Checkpoints (one directory per streaming query)

`checkpoints/dlq`, `checkpoints/q1_events`, `checkpoints/q2_kpis`, `checkpoints/q3_sustained` (all git-ignored).
