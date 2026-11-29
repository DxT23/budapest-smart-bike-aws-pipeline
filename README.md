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
