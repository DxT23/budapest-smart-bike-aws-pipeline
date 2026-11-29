# budapest-smart-bike-aws-pipeline
# Weather- & Calendar-Responsive Smart City Bike Rebalancing Pipeline (Budapest)

An end-to-end, 100% serverless data engineering pipeline built on AWS that ingests live bike-share availability, hyper-local weather conditions, and dynamic public holiday calendars for **Budapest (MOL Bubi)** to optimize rebalancing van dispatch.

---

## 1. Business Problem & Use Case

### The Operational Bottleneck
In urban bike-sharing networks like Budapest's **MOL Bubi** (700 stations), commuter and weekend demand creates severe spatial imbalances: high-traffic transit hubs and residential docks empty out (`num_bikes_available = 0`), while destination docks fill completely (`num_docks_available = 0`). Operations vans continuously drive across the city to redistribute bicycles between stations.

### Why Current Operations Fail
* **Disconnected Data Silos:** Dispatchers rely on static weekly spreadsheets and fixed schedules without real-time visibility into weather or calendar shifts.
* **Weather Blindness:** Sudden rain or freezing temperatures (e.g., `1.3°C` observed during live ingestion) drastically reduce casual ridership, causing vans to waste fuel and labor running unnecessary routes.
* **Calendar Shifts:** Commuter rush-hour patterns invert on weekends and Hungarian national holidays (e.g., March 15, August 20, Easter Monday), shifting demand from business districts to parks and residential areas.

### Project Goal
Deliver an automated, serverless hourly data pipeline on AWS that integrates live dock status, Budapest weather, and dynamic Hungarian holiday data into a queryable Parquet data lake—enabling Operations to cut empty-dock incidents by **25%** while keeping total cloud infrastructure costs under **$10.00/month**.

---

## 2. Stakeholders & Business Value

| Stakeholder | Role | Specific Business Value |
| :--- | :--- | :--- |
| **Operations Manager** | Fleet & Dispatch Lead | Receives prioritized `CRITICAL: EMPTY` and `CRITICAL: FULL` station alerts enriched with weather and day-type context, reducing wasted van fuel, labor hours, and vehicle wear. |
| **Data Analyst** | BI & Reporting | Eliminates manual CSV downloads and Excel merging; queries a clean, partitioned Parquet table directly via standard SQL in Amazon Athena. |
| **City Commuters** | End Riders | Experiences higher bike and empty-dock availability at key Budapest transit hubs during peak hours. |

---

## 3. Pipeline Architecture & Cost Analysis
### 4-Stage Serverless Medallion Architecture

```text
[1. MOL Bubi GBFS API]  ──┐
[2. Open-Meteo API]     ──┼──► [EventBridge (rate: 1 hr)] ──► [AWS Lambda (Python 3.12)]
[3. Nager.Date HU API]  ──┘                                           │
                                                                      ▼
                                                      [Amazon S3: Raw Zone (Bronze)]
                                                      /raw/<source>/year=/month=/day=/hour=
                                                                      │
                                                                      ▼
                                                    [AWS Glue 6.0 ETL (PySpark 4.1)]
                                                     • Schema validation & quarantine (/errors/)
                                                     • Join Bikes + Weather + HU Holidays
                                                     • Derive utilization_rate & day_type
                                                                      │
                                                                      ▼
                                                   [Amazon S3: Curated Zone (Silver/Gold)]
                                                   Snappy-compressed Parquet (/year=/month=/day=/)
                                                                      │
                                                                      ▼
                                                [Glue Data Catalog] + [Amazon Athena SQL]
```

### Data Sources Integrated (3 Live APIs)
1. **MOL Bubi GBFS Feed (`https://gbfs.urbansharing.com/molbubi.hu/gbfs.json`):** Auto-discovers and fetches live `station_information` (coordinates, dock capacity) and `station_status` (available bikes, available docks, renting status) across 700 stations.
2. **Open-Meteo Weather API (`api.open-meteo.com`):** Fetches real-time meteorological telemetry for Budapest (`47.4979° N, 19.0402° E`), including temperature (`°C`), apparent temperature, humidity, precipitation, rain (`mm`), and wind speed.
3. **Nager.Date Public Holidays API (`date.nager.at/api/v3/PublicHolidays/{year}/HU`):** Dynamically parameterized at runtime with the current UTC year so it automatically tracks fixed and movable Hungarian public holidays (e.g., Easter Monday, Whit Monday) year after year without hardcoded dates.

### Key Architectural Decisions & Monthly AWS Cost Model
* **Serverless Compute vs. Dedicated EC2:** Hourly ingestion takes `< 15 seconds` and Glue ETL takes `~1 minute`. Running an always-on EC2 instance wastes ~58 minutes per hour in idle compute, whereas Lambda and Glue bill strictly per execution.
* **Columnar Parquet + Date Partitioning:** Converting raw JSON into Snappy-compressed Parquet reduces storage footprint by **~80%** and enables Athena to scan only queried columns (`3.93 KB – 25.98 KB` per query in production), cutting query costs by **>85%**.
* **Glue 6.0 Upgrade:** Upgrading the Spark job from Glue 4.0 (`$0.44/DPU-hr`) to **Glue 6.0** (Apache Spark 4.1, `$0.308/DPU-hr`) reduced ETL compute costs by **30%**.

| AWS Service | Sizing & Runtime Assumptions (720 hrs/mo) | Est. Monthly Cost |
| :--- | :--- | :--- |
| **AWS Lambda** | 720 runs/mo, 256 MB RAM, ~15s avg runtime | **$0.02** (Free Tier) |
| **Amazon EventBridge** | 1 scheduled rule (`rate(1 hour)`) | **$0.00** (Free Tier) |
| **Amazon S3** | 5 GB Standard Storage + PUT/GET requests | **$0.15** |
| **AWS Glue 6.0 ETL** | Hourly PySpark job (2 G.1X workers, ~1 min) | **$3.70** *(or $5.28 on Glue 4.0)* |
| **Glue Data Catalog & Crawler** | 1 DB, 1 table, weekly schema crawl | **$0.45** |
| **Amazon Athena** | ~150 GB Parquet scanned/mo ($5/TB) | **$0.75** |
| **External Data APIs** | GBFS, Open-Meteo, Nager.Date (Open Data) | **$0.00** |
| **TOTAL ESTIMATED COST** | | **~$5.07 – $6.65 / month** |

---

## 4. Key Performance Indicators (KPIs)

| KPI | Target | Calculation / Formula | How It Is Measured in the Pipeline |
| :--- | :--- | :--- | :--- |
| **1. Data Freshness (Latency)** | `< 15 minutes` from top of hour | `T_curated_write - T_scheduled_trigger` | Monitored via `event_ts` timestamps in Athena and CloudWatch execution duration logs (`Lambda ~10s + Glue ~60s`). |
| **2. Pipeline Reliability** | `>= 99.0%` monthly success rate | `(Successful Hourly Runs / Total Scheduled Runs) * 100` | Tracked via AWS Lambda & Glue job run history (`Succeeded` vs. `Failed`) and CloudWatch invocation metrics. |
| **3. Data Correctness (Quality)** | `< 1.0%` quarantined records | `(Quarantined Records / Total Ingested Records) * 100` | Enforced in Glue PySpark (`station_id IS NOT NULL AND capacity > 0`), routing invalid rows to `errors/glue_quarantine/`. |
| **4. Station Imbalance Rate (Business KPI)** | `-25%` empty-dock incidents | `(Empty Dock Snapshots / Total Station Snapshots) * 100` | Computed directly in Athena (`SUM(CASE WHEN is_empty_dock THEN 1 ELSE 0 END) / COUNT(*)`), segmented by `day_type` and `rain_mm`. |
| **5. Cost Efficiency** | `<= $10.00 / month` | `Sum of AWS Service Usage Charges` | Monitored via AWS Billing / Cost Explorer against the `$5.07–$6.65/mo` baseline and `$15` budget alarm. |

*References for KPI Methodology:*
* *GBFS Standard v2.3+ (MobilityData):* Defines `num_bikes_available`, `num_docks_available`, and `capacity` metrics used for dock utilization and empty-dock incident ratios.
* *AWS Well-Architected Framework (Data Analytics Lens):* Defines pipeline freshness, operational reliability, and columnar scan cost optimization benchmarks.

---

## 5. Implementation & Interpretation of Results

### Execution & Proof of Continuous Operation
1. **Automated Ingestion (`src/lambda_ingest.py`):** Deployed on AWS Lambda (`Python 3.12`) triggered automatically every hour via Amazon EventBridge (`rate(1 hour)`). Each execution writes timestamped, partitioned JSON objects (`year=YYYY/month=MM/day=DD/hour=HH`) across `raw/mol_bubi/`, `raw/weather/`, and `raw/holidays/`.
2. **Distributed Transformation (`src/glue_etl_refine.py`):** Executed on **AWS Glue 6.0 (Spark 4.1)**. Reads all historical date partitions recursively, validates schemas, joins all 3 sources on hourly timestamps and calendar dates, and writes Snappy-compressed Parquet to `curated/budapest_bike_weather/`.
3. **Catalog & SQL Serving (`sql/athena_queries.sql`):** Registered via AWS Glue Crawler (`budapest_bike_db.budapest_bike_weather`) and queried in Amazon Athena.

### Interpretation of Live Production Results
Across multiple automated hourly ingestion runs on **November 29, 2026** (`1,400` total station-hour records across `700` active Budapest stations):
* **Weather & Calendar Context:** Live telemetry recorded an ambient temperature of **`1.3°C`** (`0.0 mm` precipitation) on a **`Weekend`** (`is_public_holiday = false`).
* **Imbalance Distribution:** System-wide dock utilization averaged **`85.8%`**, yet **310 station snapshots (`22.1%`)** experienced critical empty-dock shortages (`0` bikes available) while **481 station snapshots (`34.4%`)** were completely full (`0` free docks).
* **Actionable Dispatch Insights:** Query 2 immediately surfaced high-capacity hubs requiring urgent van drop-offs—such as **Bem József tér** (`0 / 74` bikes available) and **Fény utcai piac** (`0 / 57` bikes available)—while identifying full stations (`utilization_rate >= 1.0`, e.g., **Rátz László utca 8.**) where vans can pick up surplus bikes.
* **Query Performance:** Partitioned Parquet enabled Athena to scan just **`3.93 KB`** for full-table KPI aggregations in **`1.006 seconds`**, validating both technical scalability and cost efficiency.

---

## 6. Repository Structure

```text
├── README.md                      # Complete architecture, KPI, cost & results documentation
├── src/
│   ├── lambda_ingest.py           # AWS Lambda function ingesting GBFS, Open-Meteo & Nager.Date
│   └── glue_etl_refine.py         # AWS Glue 6.0 PySpark ETL transformation & Parquet writer
├── sql/
│   └── athena_queries.sql         # Analytical & KPI verification SQL queries for Amazon Athena
└── images/                        # AWS execution screenshots (Lambda, EventBridge, Glue, Athena)
```
