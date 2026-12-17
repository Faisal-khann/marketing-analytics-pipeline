# Marketing Analytics Pipeline

[![Live Power BI Dashboard](https://img.shields.io/badge/Power%20BI-View%20Live%20Dashboard-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](https://app.powerbi.com/view?r=eyJrIjoiYmM0NTZjZDYtZWYxYy00OGEyLWI1ZTYtZmRjNTgyYWI2NzRlIiwidCI6IjQyYjUxMzUzLTZhMzctNDA5Zi1hMmZlLTc3OGE5YmUzMTllNCJ9)

End-to-end data engineering and analytics pipeline built with **Databricks (PySpark)**, **AWS S3**, **PostgreSQL**, and **Power BI**.

This repository implements a **Medallion Architecture (Bronze -> Silver -> Gold)**, syncs curated Parquet tables to an AWS S3 external volume, loads `902,755` deduplicated session rows into PostgreSQL for SQL analysis, and serves a 4-page Power BI report.

> **Interactive Report:** [Open Dashboard](https://app.powerbi.com/view?r=eyJrIjoiYmM0NTZjZDYtZWYxYy00OGEyLWI1ZTYtZmRjNTgyYWI2NzRlIiwidCI6IjQyYjUxMzUzLTZhMzctNDA5Zi1hMmZlLTc3OGE5YmUzMTllNCJ9) : 4 pages covering Executive Marketing Overview, Traffic Source & Campaign, Geography Performance, and Device Performance.

---

## What Problem Does This Project Solve?

Businesses collect high-volume website analytics data containing sessions, visitors, traffic channels, campaign attribution, device details, geography, engagement, and transaction revenue. In its raw form, this data arrives with deeply nested JSON payloads, duplicate session records, and unstandardized metrics—making direct SQL or BI analysis slow and error-prone.

This project builds a repeatable end-to-end data pipeline that:

1. Ingests the raw CSV dataset (`903,653` sessions);
2. Profiles and validates source schemas, nulls, and key integrity;
3. Parses nested JSON fields into typed, flat columns;
4. Cleans, deduplicates, and standardizes session-level records;
5. Stores a partitioned, reusable Silver dataset in Snappy Parquet on AWS S3;
6. Builds business-ready Gold aggregate tables for core marketing KPIs;
7. Loads session-level data into PostgreSQL for ad-hoc SQL analysis;
8. Benchmarks PostgreSQL query performance with `EXPLAIN ANALYZE` and indexing; and
9. Exposes executive insights through an interactive 4-page Power BI dashboard.

The goal is not simply to build a dashboard—it is to demonstrate how raw, semi-structured event data is engineered into reliable, analysis-ready information.

---

## Architecture & Flow

```text
[1] SOURCE        Kaggle "GA Customer Revenue Prediction" train.csv
                  903,653 sessions, Aug 2016 - Aug 2017
                        |  manual upload
                        v
[2] DATABRICKS    /Volumes/marketing_analytics/default/raw_data/train.csv
    (PySpark)           |  01  profile (read-only)
                        |  02  parse + flatten 4 JSON columns
                        |  03  clean, cast, flag, de-duplicate
                        v
                  analytics_data/cleaned_sessions/        Parquet
                        |  04  build Silver
                        v
                  silver/sessions/                        Parquet, Snappy, partitioned by year/month
                        |                 \
                        |                  +--> silver/csv_export/   one CSV file (feeds PostgreSQL)
                        |  05  build Gold
                        v
                  gold/sessions/<6 tables>/               Parquet, Snappy
                        |  06  copy Silver + Gold, verify row counts
                        v
[3] AWS S3        s3://marketing-analytics-faisal/marketing-analytics/{silver,gold}/sessions/

[4] LOCAL         silver/csv_export  -- manual download -->  data/processed/silver/silver_sessions.csv
                        |  sql/schema/  (create table, COPY, fix, index)
                        v
[5] POSTGRESQL    marketing_analytics.public.fact_sessions    902,755 rows
                        |  sql/analytical_queries/01_marketing_analysis.sql
                        v
                  SQL analysis: 10 business queries + data checks

[6] POWER BI      6 Gold tables + _measures table  -->  powerbi/marketing_analytics.pbix  (4 pages)
```

---

## Medallion Layers & Data Locations

| Stage / Layer | Location | Format | Producer |
|---|---|---|---|
| Bronze (local raw) | `data/raw/train.csv` | CSV (1.5 GB) | Kaggle download |
| Bronze (Databricks) | `/Volumes/marketing_analytics/default/raw_data/train.csv` | CSV | Manual upload |
| Cleaned intermediate | `/Volumes/marketing_analytics/default/analytics_data/cleaned_sessions/` | Parquet | Notebook 03 |
| Silver | `/Volumes/marketing_analytics/default/silver/sessions/` | Snappy Parquet (partitioned by `session_year` / `session_month`) | Notebook 04 |
| Silver CSV export | `/Volumes/marketing_analytics/default/silver/csv_export/` | Single CSV | Notebook 04 |
| Silver CSV (local) | `data/processed/silver/silver_sessions.csv` | CSV (240 MB) | Manual download |
| Gold | `/Volumes/marketing_analytics/default/gold/sessions/<table>/` | Snappy Parquet (6 tables) | Notebook 05 |
| AWS S3 | External volume `marketing_s3_volume` at `s3://marketing-analytics-faisal/marketing-analytics/{silver,gold}/sessions/` | Snappy Parquet | Notebook 06 |
| PostgreSQL | `marketing_analytics.public.fact_sessions` | Table (`902,755` rows, 33 columns) | `sql/schema/` scripts |
| Power BI | `powerbi/marketing_analytics.pbix` | PBIX (4 report pages + `_measures`) | Power BI Desktop |

---

## Key Pipeline Numbers

| Metric | Value |
|---|---|
| Raw rows (`train.csv`) | `903,653` |
| Rows failing required key checks (`fullVisitorId`, `session_date`, `visitId`) | `0` |
| Duplicate `sessionId` rows removed | `898` |
| Silver rows (= expected `fact_sessions` rows) | `902,755` |
| Unique visitors | `714,167` |
| Date range | Aug 2016 – Aug 2017 |
| Sessions with revenue | `11,499` (`11,515` in raw before deduplication) |
| Total revenue (after dividing by `1,000,000`) | `1,537,889.55` |

---

## Repository Structure

```text
├── data/
│   ├── raw/
│   │   └── train.csv
│   └── processed/
│       └── silver/
│           ├── silver_sessions.csv
│           └── datestyle.sql
├── notebooks/
│   ├── 01_dataset_profiling.ipynb.py
│   ├── 02_json_flattening.py
│   ├── 03_data_cleaning.py
│   ├── 04_silver_layer.py
│   ├── 05_gold_layer.py
│   └── 06_databrick_aws.py
├── sql/
│   ├── schema/
│   │   ├── 01_create_tables.sql
│   │   ├── 02_data_loding.sql
│   │   ├── 03_data_alteration.sql
│   │   ├── 04_data_copying.sql
│   │   └── 05_indexes.sql
│   └── analytical_queries/
│       ├── 01_marketing_analysis.sql
│       └── data_alteration.sql
├── powerbi/
│   └── marketing_analytics.pbix
├── project_flow.md
└── project_overview.md
```

---

## Pipeline Steps

1. **Profile (`notebooks/01_dataset_profiling.ipynb.py`):** Reads `train.csv` with `inferSchema` off in `PERMISSIVE` mode, inspects the 12 raw columns (`device`, `geoNetwork`, `totals`, and `trafficSource` hold JSON strings), checks nulls/blanks and duplicate `(fullVisitorId, visitId)` pairs, and prints channel/traffic distributions without writing output.
2. **Flatten JSON (`notebooks/02_json_flattening.py`):** Detects JSON columns on a 100-row sample, parses them with explicit `StructType` schemas via `from_json()`, and leaves `df_flat` in memory.
3. **Clean & Deduplicate (`notebooks/03_data_cleaning.py`):** Runs `02_json_flattening` via `%run`, casts dates/timestamps/integers, scales `transaction_revenue_raw / 1,000,000` to `decimal(20,6)`, normalizes `campaign`, builds `0/1` flags (`is_bounced`, `is_new_visit`, `has_transaction`, `is_returning_visit`), drops `898` duplicate `sessionId` rows (`903,653 -> 902,755`), and writes `analytics_data/cleaned_sessions/` as Parquet.
4. **Build Silver (`notebooks/04_silver_layer.py`):** Adds `session_year` and `session_month`, retains the 33 Silver columns, writes Snappy Parquet partitioned by `session_year` and `session_month` to `silver/sessions/`, and exports a single CSV to `silver/csv_export/`.
5. **Build Gold (`notebooks/05_gold_layer.py`):** Generates six Snappy Parquet aggregate tables under `gold/sessions/`:
   - `channel_performance` (`channelGrouping`)
   - `traffic_source` (`source`, `medium`)
   - `campaign_performance` (`campaign`, `source`, `medium`)
   - `device_performance` (`device_category`)
   - `geography_performance` (`country`, `region`, `city`)
   - `monthly_revenue` (`year`, `month`)
6. **Sync to AWS S3 (`notebooks/06_databrick_aws.py`):** Creates external volume `marketing_s3_volume` at `s3://marketing-analytics-faisal/marketing-analytics/`, copies Silver (unpartitioned on S3) and the six Gold tables, verifies row counts, and checks `PAR1` header/footer bytes.
7. **Load PostgreSQL (`sql/schema/`):** Creates `public.fact_sessions` (`01_create_tables.sql`), alters `is_mobile` to `BOOLEAN` before loading (`03_data_alteration.sql`), runs bulk `COPY` with `ISO, DMY` date handling and reconstructs `"fullVisitorId"` from `"sessionId"` (`02_data_loding.sql`), sets database `datestyle` (`03_data_alteration.sql`), and adds indexes with `EXPLAIN ANALYZE` checks (`05_indexes.sql`).
8. **Analyze & Visualize (`sql/analytical_queries/01_marketing_analysis.sql` & `powerbi/marketing_analytics.pbix`):** Runs 10 business queries plus data checks in PostgreSQL, and presents the Gold tables and `_measures` across 4 Power BI pages (*Executive Marketing Overview*, *Traffic Source & Campaign*, *Geography Performance*, and *Device Performance*).

---

## How to Run End-to-End

1. Upload `data/raw/train.csv` to `/Volumes/marketing_analytics/default/raw_data/` in Databricks.
2. Run `01_dataset_profiling.ipynb.py` if you want a read-only profile.
3. Run `03_data_cleaning.py` (which invokes `02_json_flattening.py`) to write `cleaned_sessions/`.
4. Run `04_silver_layer.py` to write partitioned Silver Parquet and the single CSV export.
5. Run `05_gold_layer.py` to build the six Gold Parquet tables.
6. Run `06_databrick_aws.py` to copy Silver and Gold to S3 (skip its first cell if `marketing_s3_volume` already exists).
7. Download `silver/csv_export/part-*.csv` to `data/processed/silver/silver_sessions.csv` **without opening or saving it in Excel**.
8. Create database `marketing_analytics` in PostgreSQL and run:
   - `sql/schema/01_create_tables.sql`
   - First line of `sql/schema/03_data_alteration.sql` (`ALTER TABLE ... is_mobile TYPE BOOLEAN ...`)
   - `sql/schema/02_data_loding.sql`
   - Remaining statements in `sql/schema/03_data_alteration.sql`
   - `sql/schema/05_indexes.sql`
   *(Skip `sql/schema/04_data_copying.sql` and duplicate `data_alteration.sql` files to avoid duplicate loads.)*
9. Confirm `SELECT COUNT(*) FROM fact_sessions;` returns `902,755`, then run `sql/analytical_queries/01_marketing_analysis.sql`.
10. Open `powerbi/marketing_analytics.pbix` and refresh the report, or explore the [Live Power BI Dashboard](YOUR_LIVE_POWER_BI_URL_HERE).

---

## Known Caveats & Current State

* **Empty `transactions` field:** `totals.transactions` is absent/null across all `903,653` rows in this CSV; `has_transaction` currently evaluates `transactions > 0` (`0` for all rows) rather than `transaction_revenue > 0`.
* **Excel CSV formatting:** Opening `silver_sessions.csv` in Excel converts `fullVisitorId` to scientific notation (`3.02E+18`), reformats `session_date` to `DD-MM-YYYY`, and uppercases booleans (`FALSE`). Keep the CSV untouched in Excel or rely on the SQL repair in `02_data_loding.sql`.
* **Non-additive unique visitors:** Summing `unique_visitors` across Gold dimension tables (`735,767` across channels, `724,003` across cities) exceeds the true deduplicated visitor count (`714,167`); use distinct visitor measures in Power BI rather than summing Gold `unique_visitors`.
* **Time zones:** `session_date` reflects the source `date` field while `session_timestamp` is UTC, which can differ near midnight.
* **Notebook re-runs & repo status:** `03_data_cleaning.py` uses a workspace `%run` path to `02_json_flattening.py`, `06_databrick_aws.py` uses `CREATE EXTERNAL VOLUME` without `IF NOT EXISTS`, and the folder is not yet initialized as a Git repository. For full execution notes, see [project_flow.md](project_flow.md) and [project_overview.md](project_overview.md).
