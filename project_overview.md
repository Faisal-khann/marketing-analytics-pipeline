# Marketing Analytics Data Pipeline

## Project understanding and interview preparation guide

> **Project status note:** This document describes the intended project
> design and the reasoning behind it. Do not describe a component as
> completed until you have implemented it, tested it, and can show the
> output. Replace all placeholders and planned choices with your actual
> results as the project progresses.

------------------------------------------------------------------------

## 1. Project at a glance

**Project name:** Marketing Analytics Data Pipeline\
**Domain:** Digital marketing / web analytics\
**Dataset:** Google Analytics Customer Revenue Prediction (`train.csv`,
Kaggle competition dataset)\
**Core technologies:** Python, PySpark, PostgreSQL, AWS S3, SQL, Power
BI\
**Development environment:** Windows 11, VS Code, Databricks Free
Edition, PostgreSQL, AWS Free Tier account

### What problem does this project solve?

A business receives website-analytics data containing sessions,
visitors, traffic channels, campaign/source information, device details,
geography, engagement and transaction revenue. The raw data is nested
and difficult to analyze directly.

The project builds a repeatable data pipeline that:

1.  ingests the raw CSV;
2.  profiles and validates the source data;
3.  parses nested JSON fields into usable columns;
4.  cleans and standardizes session-level records;
5.  stores a reusable, structured Silver dataset;
6.  creates Gold analytical tables for business questions;
7.  loads session-level data into PostgreSQL for SQL analysis;
8.  exposes the results through Power BI dashboards; and
9.  benchmarks selected SQL and PySpark operations.

The goal is not simply to make a dashboard. The goal is to demonstrate
how raw analytics data becomes reliable, analysis-ready information.

### Important scope limitation

This dataset contains web analytics and transaction-revenue information.
The listed source fields do **not** provide advertising spend,
impressions or clicks. Therefore, this project cannot truthfully
calculate **ROAS, CAC, CPC or CPM** from this dataset alone. It can
analyze sessions, revenue, transactions, conversion, bounce behaviour,
channels, traffic sources, campaigns, devices and geography.

------------------------------------------------------------------------

## 2. Business scenario and questions

Imagine an e-commerce business wants to understand how visitors arrive
at its website and which types of sessions are associated with
transactions and revenue.

The project should help answer questions such as:

-   How many sessions and unique visitors are present?
-   Which marketing channels bring the most sessions?
-   Which channels have the highest transaction conversion rate?
-   Which source/medium combinations generate the most revenue?
-   Which campaigns are associated with stronger revenue or conversion?
-   How do device categories and browsers differ in conversion?
-   Which countries or regions contribute the most revenue?
-   How do sessions, transactions and revenue change over time?
-   What is the difference between new-visit sessions and
    returning-visit sessions?
-   Are there high-traffic segments with weak conversion?

These are descriptive and diagnostic questions. The dataset does not
prove that a campaign caused a revenue change. Use language such as
"associated with" rather than making causal claims.

------------------------------------------------------------------------

## 3. Understand the dataset before writing transformations

The downloaded file is:

``` text
data/raw/train.csv
```

The source is the Google Analytics Customer Revenue Prediction
competition dataset. It contains one row per website session in the
competition's training data, subject to verifying the actual file and
its grain.

The source commonly includes columns such as:

  -----------------------------------------------------------------------
  Source column                       Meaning
  ----------------------------------- -----------------------------------
  `channelGrouping`                   Google Analytics channel grouping
                                      for the session

  `date`                              Session date, commonly formatted as
                                      `yyyyMMdd`

  `device`                            JSON string containing browser,
                                      operating system and device details

  `fullVisitorId`                     Visitor identifier; preserve it as
                                      a string

  `geoNetwork`                        JSON string containing
                                      location/network attributes

  `sessionId`                         Session identifier, if present in
                                      the downloaded file

  `socialEngagementType`              Social engagement classification;
                                      not the same as channel

  `totals`                            JSON string containing session
                                      totals, hits, pageviews and
                                      revenue-related fields

  `trafficSource`                     JSON string containing source,
                                      medium, campaign and related
                                      attributes

  `visitId`                           Visit/session identifier supplied
                                      by the source

  `visitNumber`                       Visit sequence number for the
                                      visitor

  `visitStartTime`                    Unix epoch time in seconds
  -----------------------------------------------------------------------

**Verify the actual schema.** Do not assume every listed column exists
in your copy. Kaggle files and prepared extracts can differ. The first
profiling notebook must print the column names and data types.

### Nested JSON fields

Some columns are JSON stored as text. For example, `device` may contain
browser and device category attributes. These fields are not immediately
convenient for SQL or Power BI. PySpark's `from_json()` function can
parse them using an explicit schema.

Typical fields to investigate include:

-   `device`: browser, operating system, device category, mobile flag;
-   `geoNetwork`: continent, subcontinent, country, region, city;
-   `totals`: visits, hits, pageviews, bounces, new visits,
    transactions, transaction revenue;
-   `trafficSource`: source, medium, campaign, keyword, ad content,
    direct-traffic flag.

The exact available fields must be confirmed from the actual JSON
values. An explicit schema is preferable to blindly inferring every
nested field.

### Important data concepts

-   **Visitor:** a person/browser identity represented by
    `fullVisitorId` in the source.
-   **Session:** one visit to the website. A visitor can have multiple
    sessions.
-   **Transaction:** a purchase/transaction recorded for a session.
-   **Converted session:** a session with one or more transactions,
    according to the project's chosen definition.
-   **Channel:** a broad traffic grouping such as Organic Search,
    Direct, Referral or Paid Search.
-   **Source/medium:** a more specific traffic attribution pair, such as
    `google / organic`.
-   **Campaign:** campaign label associated with the traffic source.

Do not confuse `socialEngagementType` with `channelGrouping`.

### Revenue scaling

In this competition dataset, `totals.transactionRevenue` is commonly
represented in millionths of the currency unit. Validate the field and
its values before converting it. Keep the raw value and create a clearly
named normalized revenue column, for example:

``` python
transaction_revenue = transaction_revenue_raw / 1_000_000
```

Do not apply the conversion twice. Document the unit in the data
dictionary.

------------------------------------------------------------------------

## 4. Architecture and data flow

### Logical architecture

``` text
Kaggle train.csv
       |
       v
Local project: data/raw/train.csv
       |
       v
AWS S3 - Bronze (raw source copy)
       |
       v
Databricks / PySpark
  - Read and profile
  - Parse nested JSON
  - Clean and standardize
  - Validate records
       |
       +----------------------+
       |                      |
       v                      v
Silver session dataset    Gold aggregate datasets
(Parquet)                 (Parquet)
       |                      |
       v                      v
PostgreSQL fact table     Power BI / SQL analysis
       |
       v
SQL analytical queries
       |
       v
Power BI dashboards (can also connect to PostgreSQL)
```

This is a logical target architecture, not a claim that every connection
is already working. Databricks Free Edition capabilities, workspace
configuration and networking can limit direct S3 or PostgreSQL
connectivity. Test the actual environment before committing to a
specific transfer method.

### What each layer means

**Bronze --- raw data**

-   Stores the original source file with minimal or no transformation.
-   Preserves the source for traceability and reprocessing.
-   In this project, the raw `train.csv` is copied to an S3 Bronze
    location if the AWS integration is available.
-   Keep the original local file in `data/raw/` as the development
    source copy.

**Silver --- cleaned, structured data**

-   Parses JSON fields.
-   Standardizes dates, timestamps, numeric values and flags.
-   Handles missing or malformed values using documented rules.
-   Preserves session-level grain.
-   Stores a consistent schema, preferably in Parquet format.

**Gold --- business-ready data**

-   Contains aggregates designed around business questions.
-   Examples: channel performance, traffic-source performance, campaign
    performance, device performance, geography performance and monthly
    revenue.
-   Supports SQL analysis and dashboards without repeatedly
    recalculating every metric from raw records.

### Why use Parquet?

Parquet is a columnar file format. Analytical queries often read only a
subset of columns, so columnar storage can reduce the amount of data
read compared with scanning a row-oriented CSV. Parquet also supports
compression and typed columns.

Snappy is a common compression codec that balances compression speed and
decompression speed. Measure actual file sizes and query performance; do
not claim a specific improvement without benchmark results.

### Why use a Medallion-style design?

The Bronze/Silver/Gold separation makes the pipeline easier to debug and
maintain:

-   Bronze answers: "What did the source provide?"
-   Silver answers: "What is the cleaned, standardized record?"
-   Gold answers: "What dataset is ready for a business question?"

If a transformation rule changes, Silver and Gold can be rebuilt from
Bronze without downloading the original source again.

------------------------------------------------------------------------

## 5. Repository structure

Create this structure in VS Code:

``` text
marketing-analytics-pipeline/
│
├── data/
│   ├── raw/
│   │   └── train.csv
│   ├── processed/
│   │   ├── silver/
│   │   └── gold/
│   └── sample/
│
├── notebooks/
│   ├── 01_dataset_profiling.ipynb
│   ├── 02_json_flattening.ipynb
│   ├── 03_data_cleaning.ipynb
│   ├── 04_data_validation.ipynb
│   ├── 05_silver_layer.ipynb
│   ├── 06_gold_layer.ipynb
│   ├── 07_marketing_analysis.ipynb
│   ├── 08_postgresql_loading.ipynb
│   ├── 09_sql_analytics.ipynb
│   ├── 10_benchmarking.ipynb
│   └── 11_data_quality_testing.ipynb
│
├── src/
│   ├── ingestion/
│   ├── transformation/
│   ├── validation/
│   └── utils/
│
├── sql/
│   ├── schema/
│   │   └── create_tables.sql
│   ├── transformations/
│   └── analytical_queries/
│       ├── channel_analysis.sql
│       ├── campaign_analysis.sql
│       ├── revenue_analysis.sql
│       └── visitor_analysis.sql
│
├── aws/
│   └── s3_setup.md
├── benchmarking/
│   └── benchmark_results.csv
├── powerbi/
│   └── marketing_analytics.pbix
├── docs/
│   ├── architecture.md
│   ├── data_dictionary.md
│   ├── data_profiling.md
│   └── business_findings.md
├── tests/
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

### Where does `train.csv` go?

Put the downloaded file here:

``` text
marketing-analytics-pipeline/data/raw/train.csv
```

The local file is not automatically visible inside Databricks. Upload it
to a supported Databricks location, such as a Unity Catalog Volume, or
use another supported transfer method. A typical Volume path looks like:

``` text
/Volumes/<catalog>/<schema>/<volume>/train.csv
```

Replace the placeholders with the actual catalog, schema and volume
names in your workspace.

### Git hygiene

Do not commit the full raw dataset, processed data, credentials or
`.env` file. A basic `.gitignore` can include:

``` gitignore
.venv/
__pycache__/
*.pyc
.env
data/raw/*
data/processed/*
!data/raw/.gitkeep
!data/processed/.gitkeep
!data/sample/.gitkeep
*.parquet
*.csv
!benchmarking/benchmark_results.csv
.ipynb_checkpoints/
```

Check the ignore rules before pushing. Never upload AWS access keys,
service-account JSON files or database passwords to GitHub.

------------------------------------------------------------------------

## 6. Development plan: notebook by notebook

### Notebook 01 --- Dataset profiling

**Purpose:** Understand the data before changing it.

Tasks:

1.  Read `train.csv` with a header.
2.  Print row count, column count, column names and schema.
3.  Inspect sample records.
4.  Count nulls and empty strings by column.
5.  Check the date range.
6.  Count sessions by `channelGrouping`.
7.  Inspect source/medium and campaign values inside `trafficSource`.
8.  Count distinct visitors and session identifiers.
9.  Inspect duplicate candidate keys.
10. Record findings in `docs/data_profiling.md`.

Questions to answer:

-   How many rows are in the actual file?
-   What is the date range?
-   How many distinct visitors are represented?
-   What channel values exist, and how many sessions belong to each?
-   Which fields are nested JSON?
-   Which fields have missing or placeholder values?
-   Are there malformed JSON records?

Do not assume the dataset contains only the channel values visible in
the first few sample rows. Use a full group-by count.

### Notebook 02 --- Parse and flatten JSON

**Purpose:** Turn nested JSON strings into structured columns.

Use PySpark functions such as:

-   `from_json()`
-   `col()`
-   `select()`
-   `alias()`

Define `StructType` schemas for the nested fields after inspecting the
source JSON. Parse each JSON column, then select the fields needed for
analysis.

For example, the parsed device structure may provide:

-   `browser`
-   `operatingSystem`
-   `deviceCategory`
-   `isMobile`

The parsed traffic source may provide:

-   `source`
-   `medium`
-   `campaign`
-   `keyword`
-   `adContent`

Do not create columns for fields that do not exist in the actual source.
Check parsing failures and null rates after parsing.

### Notebook 03 --- Data cleaning and standardization

**Purpose:** Make data types and values consistent.

Typical transformations:

-   Parse `date` using the source format `yyyyMMdd`.
-   Convert `visitStartTime` from Unix epoch seconds into a timestamp.
-   Cast pageviews, hits, transactions and other count fields to
    appropriate numeric types.
-   Normalize revenue only after validating its source unit.
-   Standardize null and placeholder campaign/source values without
    inventing information.
-   Create clearly defined boolean or integer flags.

Potential derived columns:

  -----------------------------------------------------------------------
  Derived column                      Definition
  ----------------------------------- -----------------------------------
  `has_transaction`                   1 when the session has at least one
                                      transaction; otherwise 0

  `is_bounced`                        1 when the source indicates a
                                      bounce; otherwise 0

  `is_new_visit`                      1 when the source indicates a new
                                      visit; otherwise 0

  `is_returning_visit`                1 when `visitNumber > 1`; otherwise
                                      0
  -----------------------------------------------------------------------

The exact rule for `has_transaction` should be based on the validated
transaction field. If transaction counts are null, decide and document
whether null means zero or unknown.

### Notebook 04 --- Data validation

**Purpose:** Catch incorrect or unexpected records before loading
downstream tables.

Possible checks:

-   Required identifiers are not null.
-   Session date parses successfully.
-   Numeric metrics are non-negative where expected.
-   Revenue is not unexpectedly negative.
-   Parsed JSON fields have reasonable null rates.
-   The chosen session key is unique if the source grain and key
    definition support that expectation.
-   Silver row count reconciles with the accepted source rows.
-   Aggregate revenue and transaction totals reconcile between stages.

Do not delete records just because they look unusual. First identify the
reason, quantify the impact and document the treatment.

### Notebook 05 --- Build the Silver layer

**Purpose:** Produce a clean session-level dataset.

A Silver record should represent one source session. Include only
useful, validated columns, such as:

-   visitor and session identifiers;
-   session date and timestamp;
-   visit number;
-   channel, source, medium and campaign;
-   browser, operating system and device category;
-   country, region and city;
-   pageviews, hits, transactions and revenue;
-   bounce/new-visit flags.

Write the result as Parquet. Consider date-based partitioning only after
checking the date distribution and output file sizes. For a dataset of
this size, excessive partitioning can create many small files and hurt
performance.

### Notebook 06 --- Build the Gold layer

**Purpose:** Create business-facing aggregate datasets.

Recommended Gold tables:

  ------------------------------------------------------------------------------
  Gold table                     Grain                   Example measures
  ------------------------------ ----------------------- -----------------------
  `channel_performance`          One row per channel     sessions, converted
                                                         sessions, revenue,
                                                         conversion rate

  `traffic_source_performance`   One row per             sessions, converted
                                 source/medium           sessions, revenue

  `campaign_performance`         One row per             sessions, transactions,
                                 campaign/source         revenue
                                 grouping                

  `device_performance`           One row per device      sessions, conversion
                                 category/browser        rate, revenue

  `geography_performance`        One row per             sessions, visitors,
                                 country/region          revenue

  `monthly_revenue`              One row per year/month  sessions, transactions,
                                                         revenue
  ------------------------------------------------------------------------------

Important metric definitions:

**Sessions**

``` text
COUNT(session records)
```

**Converted sessions**

``` text
COUNT(session records where has_transaction = 1)
```

**Session conversion rate**

``` text
converted sessions / total sessions
```

**Revenue per session**

``` text
total revenue / total sessions
```

**Bounce rate**

``` text
bounced sessions / total sessions
```

Do not define conversion rate as `transactions / sessions` unless you
explicitly mean transactions per session. One session may contain more
than one transaction. These are different metrics.

**Unique visitors:** use a distinct count of visitor IDs at the level
being analyzed. Unique visitors are non-additive across groups: adding
channel-level unique visitors can double-count people who used multiple
channels.

### Notebook 07 --- Marketing analysis

Use Gold data to answer the business questions. Look for patterns such
as:

-   channels with high traffic but low conversion;
-   source/medium combinations associated with higher revenue per
    session;
-   differences between mobile and desktop sessions;
-   countries with strong traffic but weak revenue;
-   monthly changes in sessions, transactions and revenue.

For month-over-month change:

``` text
(current month metric - previous month metric)
/
previous month metric
```

Handle a zero or null previous-month value explicitly. Do not interpret
correlation as proof of campaign effectiveness.

### Notebook 08 --- Load data into PostgreSQL

**Purpose:** Make the session-level data available for relational SQL
analysis.

Create a database such as:

``` sql
CREATE DATABASE marketing_analytics;
```

Create a session fact table with data types appropriate to the actual
data. Common choices include:

-   visitor ID: `VARCHAR`, not an integer;
-   session ID: `VARCHAR` if present;
-   visit ID: integer/bigint if validated;
-   dates: `DATE`;
-   timestamps: `TIMESTAMP`;
-   counts: `INTEGER` or `BIGINT`;
-   revenue: `NUMERIC`.

Load the Silver data using a method supported by your environment. One
common local PostgreSQL method is `COPY` or the client-side `\copy`
command after exporting a CSV. A Databricks-to-PostgreSQL connection is
a separate integration step and may require network access and
credentials.

After loading, reconcile:

-   row counts;
-   total sessions;
-   total transactions;
-   total revenue;
-   null counts for important columns.

### Notebook 09 --- SQL analytics

Write SQL queries for:

1.  channel-level sessions, revenue and conversion;
2.  source/medium performance;
3.  campaign performance;
4.  monthly revenue and month-over-month change using `LAG()`;
5.  country-level revenue;
6.  device conversion;
7.  new-visit versus returning-visit session performance;
8.  high-traffic, low-conversion segments;
9.  visitor session frequency.

Use clear metric names and avoid joining aggregate tables at
incompatible grains.

### Notebook 10 --- Benchmarking

**Purpose:** Compare selected equivalent operations in PySpark and
PostgreSQL.

Possible workloads:

-   filter sessions by date;
-   group sessions by channel;
-   calculate monthly revenue;
-   rank campaigns by revenue;
-   join session data to a small lookup table, if one is genuinely used.

Use the same input data, equivalent logic and comparable output. Test
multiple input sizes if you can produce representative subsets, for
example 100K, 300K, 600K and the full dataset.

Record:

-   row count;
-   operation;
-   tool/engine;
-   elapsed time;
-   whether startup or connection overhead is included;
-   cold or warm run;
-   output row count and validation result;
-   machine/workspace configuration.

Do not claim "Spark is faster than SQL" from one test. PostgreSQL and
Spark have different execution models and startup overhead. A small
dataset may run faster in PostgreSQL because Spark has
distributed-processing overhead. Report what your measurements show.

### Notebook 11 --- Data quality tests

Turn important validation rules into repeatable tests. Examples:

-   visitor ID must be present;
-   date must parse;
-   transaction count must be non-negative;
-   session key uniqueness must match the documented grain;
-   Gold totals must reconcile to Silver;
-   conversion rate must be between 0 and 1 when expressed as a
    fraction.

Store test outcomes and explain failures. A pipeline is more credible
when it proves its outputs are valid.

------------------------------------------------------------------------

## 7. PostgreSQL data model

A practical starting point is a session-level fact table, for example
`fact_sessions`.

Potential columns:

  -----------------------------------------------------------------------
  Column                  Suggested type          Notes
  ----------------------- ----------------------- -----------------------
  `visitor_id`            `VARCHAR(50)`           Preserve leading zeros
                                                  and large identifiers

  `session_id`            `VARCHAR(100)`          Include only if
                                                  available and validated

  `visit_id`              `BIGINT`                Validate range and
                                                  uniqueness assumptions

  `session_date`          `DATE`                  Parsed source date

  `session_timestamp`     `TIMESTAMP`             Derived from epoch time

  `visit_number`          `INTEGER`               Session sequence for
                                                  visitor

  `channel`               `VARCHAR`               Channel grouping

  `source`                `VARCHAR`               Traffic source

  `medium`                `VARCHAR`               Traffic medium

  `campaign`              `VARCHAR`               Campaign label

  `browser`               `VARCHAR`               Device JSON field

  `device_category`       `VARCHAR`               Device JSON field

  `country`               `VARCHAR`               Geography JSON field

  `pageviews`             `INTEGER`               Session total

  `hits`                  `INTEGER`               Session total

  `transactions`          `INTEGER`               Session total

  `transaction_revenue`   `NUMERIC`               Documented normalized
                                                  unit

  `has_transaction`       `BOOLEAN` or `SMALLINT` Consistent flag type

  `is_bounced`            `BOOLEAN` or `SMALLINT` Consistent flag type
  -----------------------------------------------------------------------

Create indexes only for query patterns you actually use. Candidate
indexes include session date, channel and visitor ID. Indexes speed some
reads but consume storage and slow writes, so benchmark rather than
adding every possible index.

------------------------------------------------------------------------

## 8. Power BI dashboard plan

Connect Power BI to PostgreSQL or to the curated Gold outputs. Choose
one primary source for the report and document it.

### Page 1 --- Executive overview

-   Total sessions
-   Unique visitors
-   Total transactions
-   Total revenue
-   Session conversion rate
-   Monthly revenue trend
-   Revenue by channel
-   Top source/medium combinations

### Page 2 --- Channel performance

-   Sessions by channel
-   Converted sessions by channel
-   Conversion rate by channel
-   Revenue by channel
-   Revenue per session

### Page 3 --- Campaign and traffic source

-   Sessions and revenue by source/medium
-   Campaign-level revenue
-   Conversion rate by campaign
-   Filters for date, channel, source and medium

### Page 4 --- Visitor behaviour

-   New-visit and returning-visit session comparison
-   Sessions per visitor
-   Visit-number distribution
-   Engagement indicators such as pageviews and bounce rate

### Page 5 --- Device and geography

-   Device-category performance
-   Browser performance
-   Country/region sessions and revenue
-   Conversion differences by device and geography

Potential DAX measures (adjust names to your model):

``` dax
Total Sessions =
COUNTROWS(fact_sessions)

Unique Visitors =
DISTINCTCOUNT(fact_sessions[visitor_id])

Total Transactions =
SUM(fact_sessions[transactions])

Total Revenue =
SUM(fact_sessions[transaction_revenue])

Converted Sessions =
CALCULATE(
    [Total Sessions],
    fact_sessions[has_transaction] = TRUE()
)

Session Conversion Rate =
DIVIDE([Converted Sessions], [Total Sessions])

Revenue per Session =
DIVIDE([Total Revenue], [Total Sessions])

Bounce Rate =
DIVIDE(
    CALCULATE([Total Sessions], fact_sessions[is_bounced] = TRUE()),
    [Total Sessions]
)
```

If the flags are stored as `0/1` rather than Boolean, change the filter
expressions accordingly. Validate each measure against SQL results.

------------------------------------------------------------------------

## 9. Key technical decisions and why they matter

### Why PySpark?

PySpark provides a DataFrame API for distributed data processing and
supports structured transformations. It is useful for demonstrating
scalable data-engineering patterns, JSON parsing and columnar output.

However, this dataset may be small enough for PostgreSQL or Pandas to
handle comfortably. Using Spark is a technology-learning and
pipeline-design choice, not proof that Spark is necessary for this
dataset. Be honest about that in an interview.

### Why PostgreSQL?

PostgreSQL provides a relational layer for structured data, SQL
transformations, joins, aggregations, window functions and downstream BI
connectivity. It also lets you demonstrate practical SQL skills
independently of PySpark.

### Why AWS S3?

S3 provides object storage for durable raw and processed data. It is a
natural place to keep a raw Bronze copy and curated Parquet outputs.
Keep an eye on storage, requests, data transfer and any compute services
that may incur charges. Configure billing alerts and clean up resources
you no longer need.

### Why Power BI?

Power BI turns curated data into reports for business users. The
dashboard should answer the defined business questions, not just display
every available column.

### Why separate SQL and PySpark?

Use PySpark for ingestion and transformation work where DataFrame
processing is useful. Use PostgreSQL SQL for relational querying and
business analysis. Avoid duplicating every transformation in both tools
without a reason. For benchmarking, implement only equivalent workloads
in both systems.

------------------------------------------------------------------------

## 10. Common mistakes to avoid

1.  **Claiming ROAS or CAC:** The dataset does not include ad spend. Do
    not calculate these metrics without a separate, correctly joined
    cost dataset.
2.  **Calling transactions conversion rate:** Transactions divided by
    sessions is not necessarily converted sessions divided by sessions.
3.  **Summing unique visitors:** Distinct visitors overlap across
    channels and categories.
4.  **Treating every null as zero:** Null can mean missing, unavailable
    or not applicable. Define each treatment.
5.  **Blindly dropping duplicates:** Multiple sessions per visitor are
    expected. Define the session grain and key first.
6.  **Assuming all JSON parses successfully:** Measure parse failures
    and inspect malformed examples.
7.  **Assuming local files are visible to Databricks:** Upload the data
    to a supported workspace storage location.
8.  **Claiming S3 integration before testing it:** Verify the actual
    Databricks workspace's capabilities and permissions.
9.  **Claiming performance gains without measurements:** Benchmark with
    reproducible inputs and equivalent operations.
10. **Claiming causation from descriptive analytics:** Say "associated
    with" unless you have a causal design.
11. **Publishing secrets or raw data:** Keep credentials and large
    source files out of GitHub.
12. **Calling the project production-grade prematurely:** A portfolio
    project is not production-grade unless it has appropriate
    orchestration, monitoring, security, recovery, tests and operational
    documentation.

------------------------------------------------------------------------

## 11. Interview-ready project explanation

### 30-second version

"I built a marketing analytics data pipeline using a Google Analytics
session dataset. The raw CSV contains nested JSON fields for device,
geography, totals and traffic sources, so I use PySpark to parse, clean
and standardize the session data. I organize the data into Bronze,
Silver and Gold layers, load curated session records into PostgreSQL for
SQL analysis, and build Power BI dashboards to analyze channel,
campaign, device, geography and revenue performance."

Only use this version after you have implemented the components you
mention.

### 60--90-second version

"The business objective was to understand how website traffic sources
and visitor behaviour relate to transactions and revenue. I used the
Google Analytics Customer Revenue Prediction dataset, where each record
represents a session. I first profiled the raw data to understand its
schema, missing values, date range and channel distribution. Several
attributes were stored as JSON strings, so I defined PySpark schemas and
parsed device, geography, totals and traffic-source information into
structured columns.

"I then standardized dates, timestamps, numeric fields and transaction
indicators, and added data-quality checks around identifiers, parsing,
numeric values and aggregate reconciliation. I stored the cleaned
session-level data in a Silver Parquet layer and created Gold aggregates
for channel, source/medium, campaign, device, geography and monthly
revenue analysis. I used PostgreSQL for relational SQL analysis and
Power BI for dashboards showing sessions, converted sessions, conversion
rate and revenue. I also compared selected equivalent workloads in
PySpark and PostgreSQL, recording the environment and execution times
rather than assuming one engine would always be faster."

### Explain the architecture in one sentence

"Bronze preserves the raw source, Silver standardizes session-level
records, and Gold provides business-ready aggregates for SQL analysis
and Power BI."

### Explain the difference between Silver and Gold

"Silver is cleaned data at the source's session-level grain. Gold is
aggregated data designed for specific analytical questions, such as
channel or monthly performance."

### Explain why JSON parsing is needed

"The source stores several groups of attributes as JSON text inside CSV
columns. I parse those strings into structured Spark columns so that
fields such as browser, country, source and campaign can be filtered,
grouped and analyzed."

### Explain conversion rate

"I define session conversion rate as the number of sessions with at
least one transaction divided by total sessions. I keep that separate
from transactions per session because a session can contain multiple
transactions."

### Explain the benchmarking

"I compare equivalent operations on the same data and validate that the
outputs match. I record run time, input size, environment and whether
startup overhead is included. I don't assume Spark must be faster; for
smaller data, PostgreSQL can be faster because Spark has execution
overhead."

------------------------------------------------------------------------

## 12. Interview questions to practise

### Data and business understanding

**Q1. What is the grain of your main table?**\
A: One row per source session, after validating the source structure and
session key.

**Q2. What is the difference between a visitor and a session?**\
A: A visitor can generate multiple sessions. Session metrics count
visits; visitor metrics use distinct visitor identifiers.

**Q3. What is the difference between channel and source/medium?**\
A: Channel is a broader traffic grouping. Source/medium identifies the
specific origin and type of traffic, such as Google organic.

**Q4. Can you calculate ROAS from this dataset?**\
A: No. The dataset contains revenue-related information but does not
provide advertising spend. ROAS requires revenue divided by ad spend, so
a cost dataset would be needed.

**Q5. Does a high number of sessions mean a channel performs well?**\
A: Not necessarily. I also examine converted sessions, conversion rate
and revenue per session.

### PySpark and transformation

**Q6. Why define an explicit schema for JSON?**\
A: It controls expected field names and data types, makes
transformations predictable and avoids relying on schema inference. I
still validate parsing results because malformed or inconsistent records
can produce nulls.

**Q7. What does `from_json()` do?**\
A: It parses a JSON-formatted string column into a Spark struct or array
according to the supplied schema.

**Q8. Why preserve visitor IDs as strings?**\
A: They are identifiers, not quantities. Casting them to numeric types
can lose leading zeros or exceed numeric ranges.

**Q9. How do you handle malformed records?**\
A: I measure parsing failures, inspect examples, define a documented
handling rule and retain enough information to investigate rather than
silently dropping rows.

**Q10. Why Parquet instead of CSV?**\
A: Parquet stores typed, columnar data and supports compression. It can
be more efficient for analytical queries that read selected columns.

### SQL and metrics

**Q11. How do you calculate conversion rate?**\
A: Converted sessions divided by total sessions, where a converted
session has at least one transaction.

**Q12. Why can't you add unique visitors across channels?**\
A: The same visitor may appear in multiple channels, so summing distinct
counts across groups can double-count visitors.

**Q13. How would you calculate month-over-month revenue growth?**\
A: Aggregate revenue by month, use `LAG()` to retrieve the prior month,
then calculate the percentage change while handling a zero or missing
prior value.

**Q14. Why use indexes in PostgreSQL?**\
A: Indexes can speed up filters and joins on selected columns, but they
consume storage and add write overhead. I add them based on query
patterns and measure the impact.

### Architecture and engineering

**Q15. Why use Bronze, Silver and Gold?**\
A: They separate source preservation, data cleaning and business-ready
aggregation. This improves traceability and makes the pipeline easier to
rebuild and debug.

**Q16. What happens if the transformation logic changes?**\
A: I can rebuild Silver and Gold from the preserved Bronze source,
provided the raw input and transformation version are available.

**Q17. How do you validate the pipeline?**\
A: I check schema, required identifiers, parsing success, valid dates,
numeric ranges, duplicate assumptions and reconciliation of row counts
and key aggregates across layers.

**Q18. Why use both PySpark and PostgreSQL?**\
A: PySpark handles the DataFrame-based ingestion and transformation
workflow; PostgreSQL provides relational storage and SQL analytics. I
benchmark only equivalent workloads and explain the trade-offs.

**Q19. Is Spark necessary for under one million rows?**\
A: Not necessarily. PostgreSQL or Pandas may handle this size
efficiently. I use PySpark to demonstrate distributed data-processing
patterns and to build experience with a scalable processing framework,
while acknowledging its overhead for smaller data.

**Q20. What would you improve for production?**\
A: Add orchestration and scheduling, incremental processing, structured
logging, monitoring and alerting, retry and recovery logic, secrets
management, automated tests, data lineage and documented deployment
procedures.

------------------------------------------------------------------------

## 13. What you must be able to demonstrate

Before adding this project to your resume, make sure you can show:

-   [ ] The actual source schema and row count.
-   [ ] The dataset profiling results and date range.
-   [ ] The JSON schemas and successful parsing output.
-   [ ] The cleaning rules and examples of handled data-quality issues.
-   [ ] A Silver dataset with documented session-level grain.
-   [ ] Gold aggregates with validated metric definitions.
-   [ ] PostgreSQL table DDL and successful load/reconciliation.
-   [ ] SQL queries for the main business questions.
-   [ ] A Power BI report whose measures match SQL results.
-   [ ] Benchmark results with environment and methodology.
-   [ ] A README explaining how to reproduce the project.
-   [ ] Evidence that AWS resources and credentials are handled safely.

A project is not complete because the folders and notebooks exist. It is
complete when the pipeline runs, the outputs reconcile, the analysis
answers real questions and you can explain the decisions.

------------------------------------------------------------------------

## 14. Suggested build order

Build in this order to avoid wasting time on dashboards before the data
is trustworthy:

1.  Create the repository and put `train.csv` in `data/raw/`.
2.  Profile the actual dataset and document the schema.
3.  Inspect the nested JSON and define explicit schemas.
4.  Parse JSON and create a flattened session DataFrame.
5.  Clean and validate the data.
6.  Write and verify the Silver Parquet output.
7.  Create and verify Gold aggregate tables.
8.  Set up PostgreSQL and load the Silver session table.
9.  Write SQL queries and reconcile them with PySpark results.
10. Build Power BI pages and validate measures.
11. Add benchmarking and document the results.
12. Finalize README, architecture, data dictionary and interview notes.

**The most important rule:** do not move to the next stage just because
the code ran. Check the row counts, schema, null behaviour, metric
definitions and totals first.
