# Marketing Analytics Pipeline: Project Flow

This file describes the pipeline **as it is built today**: which file runs in what order, what each step reads and writes, and where the data ends up. The original design plan and interview notes are in [project_overview.md](project_overview.md). This file covers only what the code in this repository actually does.

The row counts and totals below were measured on 16 Dec 2026 from [data/raw/train.csv](data/raw/train.csv) and [data/processed/silver/silver_sessions.csv](data/processed/silver/silver_sessions.csv).

---

## 1. The flow at a glance.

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

**Medallion layers in this project**

| Layer | What it holds | Where |
|---|---|---|
| Bronze (raw) | Original `train.csv`, untouched | Databricks `raw_data` volume (and the local copy) |
| Silver | One cleaned row per session, 33 columns | Databricks `silver` volume, S3, local CSV, PostgreSQL |
| Gold | Six aggregate tables for business questions | Databricks `gold` volume, S3, Power BI |

---

## 2. Where the data lives

| Stage | Location | Format | Written by |
|---|---|---|---|
| Raw (local) | `data/raw/train.csv` | CSV, 1.5 GB | Kaggle download |
| Raw (Databricks) | `/Volumes/marketing_analytics/default/raw_data/train.csv` | CSV | Manual upload |
| Cleaned | `/Volumes/marketing_analytics/default/analytics_data/cleaned_sessions/` | Parquet | Notebook 03 |
| Silver | `/Volumes/marketing_analytics/default/silver/sessions/` | Parquet, Snappy, partitioned by `session_year`/`session_month` | Notebook 04 |
| Silver CSV | `/Volumes/marketing_analytics/default/silver/csv_export/` | Single CSV | Notebook 04 |
| Silver CSV (local) | `data/processed/silver/silver_sessions.csv` | CSV, 240 MB | Manual download |
| Gold | `/Volumes/marketing_analytics/default/gold/sessions/<table>/` | Parquet, Snappy | Notebook 05 |
| S3 | External volume `marketing_s3_volume` at `s3://marketing-analytics-faisal/marketing-analytics/`, folders `silver/sessions/` and `gold/sessions/<table>/` | Parquet, Snappy | Notebook 06 |
| PostgreSQL | Database `marketing_analytics`, table `public.fact_sessions` | Table | `sql/schema/` scripts |
| Power BI | `powerbi/marketing_analytics.pbix` | Power BI report | Power BI Desktop |

---

## 3. Step-by-step flow

### Step 1: Profile the raw data
**File:** [notebooks/01_dataset_profiling.ipynb.py](notebooks/01_dataset_profiling.ipynb.py) · **Runs on:** Databricks · **Writes:** nothing

- Reads `train.csv` with every column as a string (`inferSchema` off, `PERMISSIVE` mode, `"` as quote and escape character so the embedded JSON survives).
- Prints the row count, column count and schema.
- Counts sessions per `channelGrouping`.
- Lists distinct `trafficSource` values.
- Counts null or blank values per column.
- Looks for duplicate `(fullVisitorId, visitId)` pairs.

The raw file has 12 columns: `channelGrouping`, `date`, `device`, `fullVisitorId`, `geoNetwork`, `sessionId`, `socialEngagementType`, `totals`, `trafficSource`, `visitId`, `visitNumber`, `visitStartTime`. Four of them (`device`, `geoNetwork`, `totals`, `trafficSource`) hold JSON text.

### Step 2: Parse and flatten the JSON
**File:** [notebooks/02_json_flattening.py](notebooks/02_json_flattening.py) · **Writes:** nothing (leaves `df_flat` in memory)

1. Re-reads `train.csv` the same way as Step 1.
2. Detects which columns contain JSON by testing a 100-row sample.
3. Defines an explicit `StructType` schema for each JSON column and parses it with `from_json()`.
4. Checks how many sessions carry a revenue value (11,515 rows) and the minimum and maximum raw revenue.
5. Selects the flat columns into `df_flat`:

| JSON column | Fields extracted |
|---|---|
| `device` | `browser`, `operating_system`, `device_category`, `is_mobile` |
| `geoNetwork` | `continent`, `sub_continent`, `country`, `region`, `city` |
| `totals` | `visits`, `hits`, `pageviews`, `bounces`, `new_visits`, `transactions`, `transaction_revenue_raw` |
| `trafficSource` | `campaign`, `source`, `medium`, `keyword`, `ad_content`, `is_true_direct` |

The plain columns `channelGrouping`, `date`, `fullVisitorId`, `sessionId`, `visitId`, `visitNumber`, `visitStartTime` and `socialEngagementType` are carried through unchanged.

### Step 3: Clean and standardize
**File:** [notebooks/03_data_cleaning.py](notebooks/03_data_cleaning.py) · **Writes:** `analytics_data/cleaned_sessions/` (Parquet)

The notebook starts with `%run` on `02_json_flattening`, so Step 2 runs again in the same session and `df_flat` is available. You do not need to run 02 separately.

| Column | Rule |
|---|---|
| `session_date` | `to_date(date, 'yyyyMMdd')` |
| `session_timestamp` | `from_unixtime(visitStartTime)` |
| `visit_number`, `pageviews`, `hits`, `transactions`, `bounces`, `new_visits`, `visits` | Cast to integer |
| `transaction_revenue` | `transaction_revenue_raw / 1,000,000` as `decimal(20,6)`; the raw value is kept |
| `campaign` | Null, blank or `(not set)` becomes `Not Set` |
| `is_bounced` | 1 if `bounces > 0`, else 0 |
| `is_new_visit` | 1 if `new_visits > 0`, else 0 |
| `has_transaction` | 1 if `transactions > 0`, else 0 (see issue 1 in section 6) |
| `is_returning_visit` | 1 if `visit_number > 1`, else 0 |

Then it:

1. Prints a quality summary: rows, unique visitors, unique sessions, transactions, revenue and bounced sessions.
2. Splits rows into valid and invalid on the required keys `fullVisitorId`, `session_date` and `visitId`. No rows fail this check on the current data, and the invalid set is not saved.
3. Drops duplicate `sessionId` rows with `dropDuplicates`, which keeps one arbitrary copy: **903,653 → 902,755 rows (898 duplicates removed)**.
4. Creates the `analytics_data` volume and writes `cleaned_sessions/` as Parquet (overwrite).

### Step 4: Build the Silver layer
**File:** [notebooks/04_silver_layer.py](notebooks/04_silver_layer.py) · **Writes:** `silver/sessions/` (Parquet) and `silver/csv_export/` (CSV)

1. Reads `cleaned_sessions/`.
2. Adds `session_year` and `session_month`.
3. Keeps the 33 Silver columns (listed in section 4). This drops the raw `date`, `visitStartTime`, `visitNumber`, `socialEngagementType`, `visits`, `is_true_direct` and `transaction_revenue_raw`.
4. Checks the row count, distinct `sessionId` count and null `sessionId` count.
5. Creates the `silver` and `gold` volumes.
6. Writes `silver/sessions/` as Snappy Parquet partitioned by `session_year` and `session_month`, then reads it back to verify.
7. Exports Silver as a single CSV file (`coalesce(1)`, header row, nulls written as blanks) to `silver/csv_export/`. This is the file PostgreSQL loads.

### Step 5: Build the Gold layer
**File:** [notebooks/05_gold_layer.py](notebooks/05_gold_layer.py) · **Writes:** `gold/sessions/<table>/` (Parquet)

Reads Silver, checks transaction and revenue availability, then builds six aggregates. Revenue is summed with `coalesce(sum, 0)` so groups with no revenue show 0 instead of null.

| Gold table | One row per | Metrics |
|---|---|---|
| `channel_performance` | `channelGrouping` | `total_sessions`, `unique_visitors`, `total_revenue`, `bounced_sessions`, `bounce_rate` (%), `revenue_per_session` |
| `traffic_source` | `source`, `medium` | `total_sessions`, `unique_visitors`, `total_revenue`, `revenue_per_session` |
| `campaign_performance` | `campaign`, `source`, `medium` | `total_sessions`, `unique_visitors`, `total_revenue`, `revenue_per_session` |
| `device_performance` | `device_category` | `total_sessions`, `unique_visitors`, `total_pageviews`, `total_revenue`, `revenue_per_session` |
| `geography_performance` | `country`, `region`, `city` | `total_sessions`, `unique_visitors`, `total_revenue`, `revenue_per_session` |
| `monthly_revenue` | `year`, `month` | `total_sessions`, `unique_visitors`, `total_revenue`, `revenue_per_session` |

Each table is written as Snappy Parquet. The notebook ends with `SHOW STORAGE CREDENTIALS` and `SHOW EXTERNAL LOCATIONS` to prepare the S3 connection used in Step 6.

### Step 6: Copy Silver and Gold to AWS S3
**File:** [notebooks/06_databrick_aws.py](notebooks/06_databrick_aws.py) · **Writes:** S3 via the external volume

1. Creates the external volume `marketing_s3_volume` pointing at `s3://marketing-analytics-faisal/marketing-analytics/`. This needs a storage credential and an external location already set up in Databricks.
2. Copies Silver to `silver/sessions/` on S3. It is written without `partitionBy`, so on S3 `session_year` and `session_month` are ordinary columns rather than folders.
3. Copies the six Gold tables to `gold/sessions/<table>/`.
4. Verifies each Gold table by comparing source and S3 row counts.
5. Confirms the files are real Parquet by checking the `PAR1` bytes at the start and end of a file.

The raw `train.csv` (Bronze) is not copied to S3.

### Step 7: Bring the Silver CSV to the local machine (manual)
Download the `part-*.csv` file from `silver/csv_export/` and save it as `data/processed/silver/silver_sessions.csv`.

The current local file was opened and saved in Excel, which changed three things:

| Column | As written by Spark | In the current file |
|---|---|---|
| `fullVisitorId` | `3018228748476092145` | `3.02E+18` (precision lost) |
| `session_date` | `2016-11-20` | `20-11-2016` |
| `is_mobile` | `false` | `FALSE` |

The SQL in Step 8 works around all three.

### Step 8: Load PostgreSQL
**Folder:** [sql/schema/](sql/schema/) · **Database:** `marketing_analytics` · **Table:** `public.fact_sessions`

Run in this order:

| # | File | What it does |
|---|---|---|
| 1 | [01_create_tables.sql](sql/schema/01_create_tables.sql) | Creates `fact_sessions` with the 33 Silver columns. The camelCase columns are quoted: `"fullVisitorId"`, `"sessionId"`, `"visitId"`, `"channelGrouping"`. |
| 2 | First line of [03_data_alteration.sql](sql/schema/03_data_alteration.sql) | Changes `is_mobile` from `INTEGER` to `BOOLEAN`. This must run **before** the load, because the CSV holds `TRUE`/`FALSE` and an `INTEGER` column rejects those values. |
| 3 | [02_data_loding.sql](sql/schema/02_data_loding.sql) | Sets `datestyle` to `ISO, DMY` for the session, loads the CSV with `COPY`, then rebuilds `"fullVisitorId"` from the part of `"sessionId"` before the underscore (repairs the Excel damage). |
| 4 | Rest of [03_data_alteration.sql](sql/schema/03_data_alteration.sql) | Makes `ISO, DMY` the database default and checks the row count and date range. |
| 5 | [05_indexes.sql](sql/schema/05_indexes.sql) | Lists column types, runs `EXPLAIN ANALYZE` before and after adding indexes on `session_date` and `"channelGrouping"`, and adds indexes on `"fullVisitorId"` and `(source, medium)`. |

**Do not run** [04_data_copying.sql](sql/schema/04_data_copying.sql). It is an exact copy of `02_data_loding.sql` and would load every row a second time. Two other files are also duplicates: [sql/analytical_queries/data_alteration.sql](sql/analytical_queries/data_alteration.sql) is the same as `03_data_alteration.sql`, and [data/processed/silver/datestyle.sql](data/processed/silver/datestyle.sql) is its `ALTER DATABASE` line.

**Expected result:** 902,755 rows, one per `sessionId`, dated Aug 2016 to Aug 2017.

### Step 9: SQL analysis
**File:** [sql/analytical_queries/01_marketing_analysis.sql](sql/analytical_queries/01_marketing_analysis.sql)

All queries read `fact_sessions`:

| Query | Business question |
|---|---|
| Revenue by channel | Which channels bring the most revenue? |
| Overall performance | Total sessions, visitors, pageviews, hits, revenue, revenue per session |
| Channel performance | Traffic, revenue, revenue per session and bounce rate per channel |
| Source / medium | Which sources and mediums bring the most sessions and revenue? |
| Campaign performance | Revenue, revenue per session and bounce rate per campaign |
| Device performance | Sessions, pageviews and revenue by device category and mobile flag |
| Geography | Top 20 country/region/city combinations by revenue |
| Monthly trend | Sessions, visitors and revenue per month |
| New vs returning | Sessions and revenue for new and returning visitors |
| Bounce rate by channel | Which channels lose visitors on the first page? |
| Monthly by channel | Revenue per channel per month |
| Data checks | Rows with revenue, negative revenue, duplicate `sessionId` |

### Step 10: Power BI report
**File:** [powerbi/marketing_analytics.pbix](powerbi/marketing_analytics.pbix)

**Data model:** the six Gold tables plus a `_measures` table. `monthly_revenue` has a `MonthYear` column for the time axis. The data source connection is stored inside the compressed data model, so this analysis could not confirm whether the tables are loaded from S3, Databricks or local Parquet files; note the source here once confirmed. The file records a Power BI Service dataset and report ID, so it has been published to the service at least once.

| Page | Visuals |
|---|---|
| Executive Marketing Overview | KPI cards (sessions, unique visitors, revenue, revenue per session, bounce rate), monthly revenue and sessions trend, revenue by channel, channel efficiency matrix with revenue share % |
| Traffic Source & Campaign | KPI cards, top 5 sources by revenue, top 5 mediums by unique visitors, campaign performance matrix |
| Geography Performance | World map of revenue by country, top 5 countries by revenue and by visitors, country slicer, country table |
| Device Performance | Session share and revenue share donuts, revenue vs revenue per session by device, device breakdown table, key insights text |

---

## 4. Silver and `fact_sessions` columns

Grain: **one row per session**. `sessionId` is unique.

| Group | Columns |
|---|---|
| Keys | `fullVisitorId`, `sessionId`, `visitId` |
| Time | `session_date`, `session_timestamp`, `visit_number`, `session_year`, `session_month` |
| Traffic | `channelGrouping`, `source`, `medium`, `campaign`, `keyword`, `ad_content` |
| Device | `browser`, `operating_system`, `device_category`, `is_mobile` |
| Geography | `continent`, `sub_continent`, `country`, `region`, `city` |
| Session totals | `pageviews`, `hits`, `transactions`, `transaction_revenue`, `bounces`, `new_visits` |
| Flags (0/1) | `is_bounced`, `is_new_visit`, `has_transaction`, `is_returning_visit` |

---

## 5. Numbers through the pipeline

| Checkpoint | Value |
|---|---|
| Raw rows | 903,653 |
| Rows with a missing key | 0 |
| Duplicate `sessionId` rows removed | 898 |
| Silver rows (= expected `fact_sessions` rows) | 902,755 |
| Unique visitors | 714,167 |
| Date range | Aug 2016 to Aug 2017 |
| Sessions with revenue | 11,499 (11,515 in raw, before de-duplication) |
| Total revenue (after dividing by 1,000,000) | 1,537,889.55 |

---

## 6. Issues found while tracing the flow

1. **Transactions are empty, so conversion cannot be measured yet.** This version of `train.csv` has no `transactions` key inside `totals`: it appears in 0 of 903,653 rows, and only `transactionRevenue` exists. So `transactions` is null for every row, `has_transaction` is 0 for every row, and `SUM(transactions)` in SQL returns null. Fix in notebook 03: set `has_transaction` from `transaction_revenue > 0`, and treat transaction counts as unavailable.
2. **Excel changed the Silver CSV.** See Step 7. The SQL repairs it, but the cleaner fix is to load the CSV exactly as Spark wrote it and never open it in Excel. Spark writes ISO dates and full visitor IDs, so the `UPDATE` and the DMY date style are then no longer needed.
3. **`is_mobile` type mismatch.** `01_create_tables.sql` declares `INTEGER` but the data is boolean. Declaring it `BOOLEAN` in the `CREATE TABLE` removes the need for the separate `ALTER` step.
4. **Duplicate SQL files.** `02_data_loding.sql` and `04_data_copying.sql` are identical, and so are the two `data_alteration.sql` files. Keeping one of each prevents loading the data twice.
5. **Unique visitors don't add up across groups.** Each Gold table counts distinct visitors within its own groups. Summed across channels they give 735,767, and across cities 724,003, but the true total is 714,167. Any Power BI card that sums `unique_visitors` from a Gold table overstates visitors; check how the `Unique Visitors` and `Geo Unique Visitors` measures are defined.
6. **Bronze is not in S3.** The raw file stays in the Databricks `raw_data` volume; only Silver and Gold are copied to S3.
7. **Date and timestamp can disagree.** `session_date` comes from the source `date` field (the Google Analytics view's time zone), while `session_timestamp` is UTC. Around midnight they differ: one session is dated 20-11-2016 with a timestamp of 2016-11-21 02:26 UTC. Use `session_date` for daily and monthly reporting.
8. **Re-run blockers.** Notebook 03 runs notebook 02 through a `%run` path in a personal workspace folder, so it breaks if the notebooks move. Notebook 06 uses `CREATE EXTERNAL VOLUME` without `IF NOT EXISTS`, so its first cell fails on a second run.
9. **Planned in `project_overview.md` but not built yet:** a separate validation notebook, a marketing analysis notebook, PySpark vs PostgreSQL benchmarking (only the index `EXPLAIN ANALYZE` tests exist), automated data quality tests, `src/`, `docs/`, `README.md`, `requirements.txt` and `.gitignore`. The folder is not a git repository yet.

---

## 7. Re-running end to end

1. Upload `data/raw/train.csv` to `/Volumes/marketing_analytics/default/raw_data/` in Databricks.
2. Run notebook 01 (optional, profiling only).
3. Run notebook 03. It runs 02 for you and writes `cleaned_sessions/`.
4. Run notebook 04 to write Silver and the CSV export.
5. Run notebook 05 to write the six Gold tables.
6. Run notebook 06 to copy to S3. Skip its first cell if `marketing_s3_volume` already exists.
7. Download `silver/csv_export/part-*.csv` to `data/processed/silver/silver_sessions.csv` without opening it in Excel.
8. In PostgreSQL, create the `marketing_analytics` database and run the scripts in the order given in Step 8.
9. Check that `SELECT COUNT(*) FROM fact_sessions;` returns 902,755.
10. Run `sql/analytical_queries/01_marketing_analysis.sql`.
11. Open `powerbi/marketing_analytics.pbix` and refresh.
