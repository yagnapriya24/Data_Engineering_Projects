# Telecom Subscriber Churn & Usage Analytics
### End-to-End Data Engineering Project | Azure Databricks | PySpark | Lakeflow SDP

An end-to-end **Telecom Subscriber Usage & Churn Analytics** project built using **Azure Databricks Free Edition**, **Lakeflow Spark Declarative Pipelines (Python)**, **PySpark**, and the **Medallion Architecture (Bronze → Silver → Gold)**.

This project transforms raw telecom subscriber, plan, usage, and customer support ticket data into trusted, business-ready analytical datasets. It demonstrates automated ingestion, data cleaning, standardization, deduplication, validation, rejected-record management, business aggregations, and data-quality reconciliation.

The Gold layer powers a four-page **Databricks AI/BI Dashboard** for analyzing subscriber churn, customer usage, revenue performance, and customer support operations.

---

## Table of Contents

- [Business Problem](#business-problem)
- [Project Objectives](#project-objectives)
- [Architecture](#architecture)
- [Technology Stack](#technology-stack)
- [Dataset](#dataset)
- [Repository Structure](#repository-structure)
- [Data Engineering Workflow](#data-engineering-workflow)
- [Data Quality and Reconciliation](#data-quality-and-reconciliation)
- [Gold Layer Analytics](#gold-layer-analytics)
- [AI/BI Dashboard](#aibi-dashboard)
- [How to Run the Project](#how-to-run-the-project)
- [Key Outcomes](#key-outcomes)
- [Key Learnings](#key-learnings)
- [Future Enhancements](#future-enhancements)
- [Author](#author)

---

## Business Problem

Telecommunication companies generate large volumes of customer-related data, including subscriber information, service plans, data consumption, voice usage, revenue, and customer support tickets.

Raw operational data can contain duplicate subscriber records, missing values, inconsistent text formats, invalid plan information, incorrect dates, and inconsistent churn reasons. These issues can reduce the reliability of business reporting and make it difficult to identify customers at risk of leaving, understand usage patterns, analyze revenue, and monitor customer support performance.

**Project goal:** Build a repeatable data engineering pipeline that preserves raw telecom data, standardizes and validates records, separates invalid records, and publishes trusted Gold datasets for business analytics and churn monitoring.

## Project Objectives

- Ingest raw telecom CSV files into Databricks using Auto Loader.
- Implement Bronze, Silver, and Gold layers using Lakeflow Spark Declarative Pipelines.
- Preserve source data and ingestion metadata in the Bronze layer.
- Clean, standardize, and deduplicate records in the Silver layer.
- Apply validation rules to plans, subscribers, usage, and support tickets.
- Separate invalid records into rejected datasets with validation reasons.
- Build business-ready Gold materialized views.
- Reconcile Bronze records against valid and rejected Silver records.
- Analyze subscriber churn, usage, revenue, and customer support operations.
- Build an interactive four-page Databricks AI/BI Dashboard.

## Architecture

**Source CSV Files → Bronze → Silver → Gold → Databricks AI/BI Dashboard**

![Medallion Architecture](Assets/medallion_architecture.png)

| Layer | Purpose | Main Activities |
|---|---|---|
| **Bronze** | Preserve source data | Auto Loader ingestion, raw data retention, ingestion metadata |
| **Silver** | Improve data quality | Type conversion, standardization, deduplication, validation, clean and rejected records |
| **Gold** | Enable business analytics | Churn analysis, usage and revenue analytics, ticket summaries, churn-driver analysis |
| **AI/BI Dashboard** | Communicate insights | KPI cards, interactive filters, charts, and business reporting |

### Pipeline Lineage

![Pipeline Lineage](Assets/Pipeline_lineage.png)

The pipeline contains **20 tables across the three Medallion layers**: four Bronze streaming tables, twelve Silver validation/clean/rejected objects, and four Gold materialized views.

### Gold Materialized Views

| Gold View | Purpose |
|---|---|
| `gold_churn_summary` | Subscriber and churn KPIs |
| `gold_usage_summary` | Usage and revenue aggregations |
| `gold_ticket_summary` | Customer support ticket analytics |
| `gold_churn_drivers` | Churn analysis by plan, ticket, and network usage bands |

## Technology Stack

| Area | Technology |
|---|---|
| Cloud data platform | Azure Databricks Free Edition |
| Pipeline framework | Lakeflow Spark Declarative Pipelines |
| Programming language | Python |
| Distributed processing | PySpark |
| Data architecture | Medallion Architecture |
| Data ingestion | Databricks Auto Loader |
| Storage format | Delta Lake |
| Data governance | Unity Catalog |
| Data storage | Unity Catalog Volumes |
| Transformations and analytics | PySpark DataFrame API, Spark SQL, Databricks SQL |
| Visualization | Databricks AI/BI Dashboards |
| Version control | Git and GitHub |

## Dataset

The project uses four CSV source files stored in a Unity Catalog Volume.

| File | Description | Bronze Records |
|---|---|---:|
| `plans.csv` | Telecom service plan information | 8 |
| `subscribers.csv` | Subscriber and subscription information | 910 |
| `usage.csv` | Data, voice, SMS, and revenue usage | 4,787 |
| `tickets.csv` | Customer support ticket information | 1,293 |
| **Total** | | **6,998** |

### Main Data Fields

**Plans**
- `plan_id`, `plan_name`, `plan_type`
- `monthly_fee`, `data_limit_gb`, `voice_limit_minutes`
- `contract_months`

**Subscribers**
- `subscriber_id`, `subscriber_name`, `gender`, `age`, `region`
- `plan_id`, `activation_date`, `subscriber_status`
- `churn_date`, `churn_reason`

**Usage**
- `usage_id`, `subscriber_id`, `usage_date`
- `data_used_gb`, `voice_minutes`, `sms_count`
- `dropped_calls`, `revenue`

**Tickets**
- `ticket_id`, `subscriber_id`, `created_date`, `resolved_date`
- `category`, `priority`, `status`, `resolution_hours`, `escalated`

**Unity Catalog Volume location used by the project:**

```text
/Volumes/telecom/telecom_schema/landing/
```

## Repository Structure

The repository is organized as follows:

```text
Telecom_Subscriber_Churn_Project/
│
├── Assets/
│   ├── Pipeline_lineage.png
│   ├── medallion_architecture.png
│   └── silver_cleaning_steps.png
│
├── Dashboard/
│   ├── Customer_Support_Analysis.png
│   ├── Executive_Overview.png
│   ├── Subscriber_Churn_Analysis.png
│   └── Usage_Revenue_Analysis.png
│
├── Data/
│   ├── plans.csv
│   ├── subscribers.csv
│   ├── tickets.csv
│   └── usage.csv
│
├── Docs/
│   └── Telecom_Subscriber_Churn_Project_Documentation...
│
├── ETL_Pipeline_Code/
│   └── telecom_subscriber_churn_pipeline.py
│
└── README.md
```

## Data Engineering Workflow

### 1. Bronze Layer — Raw Data Ingestion

The Bronze layer ingests the four source CSV files from the Unity Catalog Volume using Databricks Auto Loader.

**Bronze tables**
- `bronze_plans`
- `bronze_subscribers`
- `bronze_usage`
- `bronze_tickets`

**Operations**
- Stream file ingestion using the `cloudFiles` source.
- Read CSV files with header support.
- Preserve original source columns.
- Capture source file metadata.
- Add an ingestion timestamp.
- Retain raw data for downstream processing.

**Bronze record counts**

| Dataset | Records |
|---|---:|
| Plans | 8 |
| Subscribers | 910 |
| Usage | 4,787 |
| Tickets | 1,293 |
| **Total** | **6,998** |

### 2. Silver Layer — Cleaning and Validation

The Silver layer transforms Bronze records into standardized, validated, clean, and rejected datasets.

Each source dataset has validated, clean, and rejected objects.

**Operations**
- Standardize text using `TRIM()`, `UPPER()`, and `INITCAP()`.
- Convert date columns safely using `try_cast()`.
- Convert numeric columns safely.
- Handle missing and invalid values.
- Detect duplicates using window functions.
- Apply business validation rules.
- Generate validation reasons for rejected records.
- Separate valid and rejected records.
- Add rejection timestamps to rejected records.

![Silver Data Cleaning Steps](Assets/silver_cleaning_steps.png)

**Silver output**

| Dataset | Bronze | Valid | Rejected |
|---|---:|---:|---:|
| Plans | 8 | 6 | 2 |
| Subscribers | 910 | 857 | 53 |
| Usage | 4,787 | 4,693 | 94 |
| Tickets | 1,293 | 1,239 | 54 |
| **Total** | **6,998** | **6,795** | **203** |

### 3. Gold Layer — Business Aggregation

The Gold layer contains four materialized views created from the validated Silver datasets.

- **`gold_churn_summary`:** Total, active, and churned subscribers with churn-rate analysis.
- **`gold_usage_summary`:** Total data usage, voice minutes, SMS count, dropped calls, and revenue.
- **`gold_ticket_summary`:** Ticket volume, status, escalation, priority, and resolution metrics.
- **`gold_churn_drivers`:** Churn analysis by plan, support-ticket frequency, and network usage bands.

These views provide structured, business-ready datasets for reporting and decision-making.

## Data Quality and Reconciliation

Data validation is applied across all four source datasets.

### Validation Coverage

| Dataset | Example validation checks |
|---|---|
| Plans | Required plan identifiers and names, valid plan type, positive fee and data limit, valid contract and voice limits, duplicate plan IDs |
| Subscribers | Required subscriber details, valid gender and region, plan reference, valid activation date and status, consistent churn date and reason, duplicate subscriber IDs |
| Usage | Required identifiers, valid subscriber relationships and dates, non-negative usage and revenue values |
| Tickets | Required identifiers, valid subscriber relationships, ticket status and priority, valid dates and resolution information |

Subscriber churn reasons are standardized. For example, `NETWORK_QUALITY` is mapped to `NETWORK`, `COMPETITOR_OFFER` to `COMPETITOR`, and `POOR_SERVICE` to `SERVICE`. Unknown churn reasons are rejected.

### Bronze-to-Silver Reconciliation

The pipeline checks that every Bronze record is accounted for as either a valid or rejected record.

**Reconciliation formula**

```text
Bronze Total = Valid Records + Rejected Records
```

| Dataset | Bronze Total | Valid | Rejected | Difference |
|---|---:|---:|---:|---:|
| Plans | 8 | 6 | 2 | 0 |
| Subscribers | 910 | 857 | 53 | 0 |
| Usage | 4,787 | 4,693 | 94 | 0 |
| Tickets | 1,293 | 1,239 | 54 | 0 |
| **Total** | **6,998** | **6,795** | **203** | **0** |

**Reconciliation status: PASS** — all 6,998 Bronze records are accounted for across the valid and rejected Silver outputs.

### Subscriber Validation Results

| Validation reason | Rejected records |
|---|---:|
| Duplicate Subscriber ID | 20 |
| Churn Status Mismatch | 8 |
| Missing Subscriber Name | 4 |
| Invalid Subscriber Status and Churn Status Mismatch | 4 |
| Invalid Churn Reason | 4 |
| Invalid Gender | 3 |
| Missing Plan ID | 3 |
| Missing Subscriber ID | 3 |
| Invalid Activation Date | 3 |
| Invalid Activation Date and Churn Status Mismatch | 1 |
| **Total rejected** | **53** |

## Gold Layer Analytics

### 1. Subscriber Churn Analysis

The churn analytics provide visibility into subscriber retention and churn patterns.

- Total, active, and churned subscribers.
- Overall churn rate.
- Churn rate by region and plan type.
- Churn rate by ticket and network usage bands.
- Churn-driver analysis.

**Validated subscriber KPIs**

| Metric | Value |
|---|---:|
| Total Subscribers | 857 |
| Active Subscribers | 705 |
| Churned Subscribers | 152 |
| Churn Rate | 17.74% |

**Regional churn rates**

| Region | Churn Rate |
|---|---:|
| Chennai | 27.11% |
| Delhi | 14.13% |
| Mumbai | 12.12% |

### 2. Usage and Revenue Analysis

- Total data consumption.
- Total voice minutes and SMS messages.
- Total dropped calls.
- Total revenue generated.
- Usage and revenue performance.

**Validated usage KPIs**

| Metric | Value |
|---|---:|
| Total Data Usage | 271,904.86 GB |
| Total Voice Minutes | 2,290,063 |
| Total SMS Count | 466,706 |
| Total Dropped Calls | 12,155 |
| Total Revenue | ₹2,695,923.73 |

### 3. Customer Support Analysis

- Total, open, and resolved support tickets.
- Escalated and high-priority tickets.
- Average resolution hours.
- Ticket volume by category.
- Monthly support ticket trends.

**Validated ticket KPIs**

| Metric | Value |
|---|---:|
| Total Tickets | 1,239 |
| Open Tickets | 102 |
| Resolved Tickets | 1,022 |
| Escalated Tickets | 115 |
| High-Priority Tickets | 334 |

### 4. Churn Driver Analysis

The `gold_churn_drivers` view combines subscriber information with plan, usage, and support-ticket insights. It supports analysis of churn by plan type, customer support ticket frequency, network usage band, and subscriber segment.

**Churn rate formula**

```sql
(churned_subscribers * 100.0) / total_subscribers
```

## AI/BI Dashboard

The project includes a four-page Databricks AI/BI Dashboard. Each page focuses on a different business area to avoid repeating the same information unnecessarily.

### Page 1 — Executive Overview

![Executive Overview](Dashboard/Executive_Overview.png)

Provides a high-level view of telecom performance through subscriber KPIs, churn rate, revenue, ticket volume, and subscriber distribution.

### Page 2 — Subscriber Churn Analysis

![Subscriber Churn Analysis](Dashboard/Subscriber_Churn_Analysis.png)

Explores churn patterns by plan type, ticket frequency, and network usage bands to identify customer segments with higher churn rates.

### Page 3 — Usage & Revenue Analysis

![Usage and Revenue Analysis](Dashboard/Usage_Revenue_Analysis.png)

Highlights data consumption, voice usage, SMS activity, dropped calls, and revenue performance.

### Page 4 — Customer Support Analysis

![Customer Support Analysis](Dashboard/Customer_Support_Analysis.png)

Monitors ticket volume, categories, open and resolved tickets, escalations, high-priority cases, and resolution performance.

## How to Run the Project

> The following steps describe the Databricks setup used for this project. Update catalog, schema, volume, and file paths if you use different names in your workspace.

### Step 1 — Create Unity Catalog Resources

Create the catalog and schemas in your Databricks workspace:

```sql
CREATE CATALOG IF NOT EXISTS telecom;

CREATE SCHEMA IF NOT EXISTS telecom.default;

CREATE SCHEMA IF NOT EXISTS telecom.telecom_schema;
```

### Step 2 — Create the Source Volume

```sql
CREATE VOLUME IF NOT EXISTS
telecom.telecom_schema.landing;
```

### Step 3 — Upload the Source Datasets

Upload these four files to the Unity Catalog Volume:

```text
plans.csv
subscribers.csv
usage.csv
tickets.csv
```

Expected source location:

```text
/Volumes/telecom/telecom_schema/landing/
```

### Step 4 — Add the Pipeline Source

Use the Python pipeline file in `ETL_Pipeline_Code/`:

```text
telecom_subscriber_churn_pipeline.py
```

The pipeline source contains the Bronze, Silver, and Gold transformations using PySpark and Lakeflow Spark Declarative Pipelines.

### Step 5 — Configure and Run the Lakeflow Pipeline

1. Create a Lakeflow Spark Declarative Pipeline.
2. Select the Python pipeline source file.
3. Configure the target catalog and schema.
4. Verify that the source Volume path matches the uploaded files.
5. Run the pipeline and check the pipeline event log for errors.

### Step 6 — Validate the Results

Run validation queries to verify:
- Bronze record counts.
- Silver valid and rejected record counts.
- Duplicate and invalid record handling.
- Subscriber churn metrics.
- Usage and revenue totals.
- Customer support ticket metrics.
- Gold aggregations.
- Bronze-to-Silver reconciliation.

### Step 7 — Build the AI/BI Dashboard

Use the four Gold materialized views as dashboard data sources:

```text
telecom.default.gold_churn_summary
telecom.default.gold_usage_summary
telecom.default.gold_ticket_summary
telecom.default.gold_churn_drivers
```

Create the four dashboard pages:
1. Executive Overview
2. Subscriber Churn Analysis
3. Usage & Revenue Analysis
4. Customer Support Analysis

## Key Outcomes

- Processed **6,998 Bronze records** across four telecom datasets.
- Produced **6,795 valid records** and **203 rejected records** in Silver.
- Achieved **zero reconciliation difference** between Bronze totals and Silver valid/rejected totals.
- Identified **857 valid subscribers**, including 705 active and 152 churned subscribers.
- Calculated a **17.74% subscriber churn rate**.
- Built four Gold materialized views for business analytics.
- Developed a four-page Databricks AI/BI Dashboard.

## Key Learnings

- Implementing Medallion Architecture in Azure Databricks.
- Using Auto Loader for automated file ingestion.
- Building streaming tables and materialized views with Lakeflow Spark Declarative Pipelines.
- Managing data assets with Unity Catalog and Volumes.
- Performing data cleaning, type conversion, and standardization with PySpark.
- Detecting duplicates using Spark window functions.
- Applying business validation rules and managing rejected records.
- Building business-oriented Gold analytical datasets.
- Implementing Bronze-to-Silver reconciliation.
- Translating operational data into business insights with AI/BI Dashboards.

## Future Enhancements

- Implement incremental processing for larger telecom datasets.
- Add machine-learning-based subscriber churn prediction.
- Develop customer segmentation using usage and behavioral patterns.
- Implement automated pipeline monitoring and failure alerts.
- Add customer lifetime value analysis.
- Build predictive customer retention strategies.
- Introduce advanced network performance analytics.

## Author

**Yagnapriya P.**

- GitHub: [@yagnapriya24](https://github.com/yagnapriya24)
- Project Repository: [Telecom Subscriber Churn Project](https://github.com/yagnapriya24/Data_Engineering_Projects/tree/main/Telecom_Subscriber_Churn_Project)

---

*This project is developed for educational, learning, and portfolio purposes. Dataset usage is subject to the original data provider's terms and licensing conditions.*
