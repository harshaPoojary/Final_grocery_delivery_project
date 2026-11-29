#  Grocery Delivery Analytics – End-to-End Data Engineering Project

An end-to-end incremental data engineering pipeline built using **Databricks, PySpark, Delta Lake, dbt, and Databricks Jobs** to transform grocery delivery transactional data into analytics-ready datasets.

This project demonstrates data ingestion, data cleansing, incremental processing, historical data tracking using **SCD Type 2**, dimensional modeling, KPI generation, and workflow orchestration.

---

##  Project Overview

The Grocery Delivery Analytics project simulates a real-world data engineering pipeline for a grocery delivery business.

The pipeline processes an initial batch of transactional data followed by incremental updates containing new orders and changes to existing records.

The processed data is transformed through the Medallion Architecture, modeled using dbt, tracked historically through dbt snapshots, and finally transformed into a dimensional data model with business KPIs.

###  Objectives

- Build an end-to-end data pipeline using Databricks.
- Implement the Medallion Architecture.
- Perform data cleaning and standardization using PySpark.
- Process incremental data without duplicating existing records.
- Implement incremental MERGE operations using dbt.
- Track historical changes using SCD Type 2.
- Build fact and dimension tables using a Star Schema.
- Generate business KPIs for analytical reporting.
- Orchestrate the complete workflow using Databricks Jobs.
- Validate pipeline correctness and idempotency.

---

##  Architecture

```text
                 SOURCE DATA
              ┌──────────────┐
              │  Batch 1 CSV │
              │  Batch 2 CSV │
              └──────┬───────┘
                     │
                     ▼
              ┌──────────────┐
              │    BRONZE   │
              │ Raw Ingestion│
              └──────┬───────┘
                     │
                     ▼
              ┌──────────────┐
              │    SILVER   │
              │ Data Cleaning│
              │ Standardize  │
              │ Validation   │
              └──────┬───────┘
                     │
                     ▼
               ┌───────────┐
               │    dbt    │
               │ Staging    │
               └─────┬─────┘
                     │
                     ▼
           ┌────────────────────┐
           │ Intermediate Model │
           │ Incremental MERGE │
           └─────────┬──────────┘
                     │
          ┌──────────┴──────────┐
          │                     │
          ▼                     ▼
  ┌───────────────┐    ┌────────────────┐
  │ dbt Snapshot  │    │ Merged Dataset │
  │    SCD Type 2 │    │ Current Orders │
  └───────────────┘    └───────┬────────┘
                              │
                              ▼
                       ┌──────────────┐
                       │    GOLD     │
                       │ Star Schema │
                       └──────┬───────┘
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
          Dimensions       Fact Table      KPI Tables
```

---

##  Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering platform |
| PySpark | Data processing and transformations |
| Delta Lake | Reliable data storage |
| dbt | SQL-based transformations and incremental modeling |
| dbt Snapshots | Historical change tracking |
| Databricks SQL | Data modeling and analytical queries |
| Databricks Jobs | Pipeline orchestration |
| GitHub | Version control and project management |

---

##  Project Structure

```text
Final_grocery_delivery_project/
│
├── notebooks/
│   ├── source_ingestion/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── validation/
│
├── models/
│   ├── staging/
│   │   ├── stg_grocery_orders_initial.sql
│   │   └── stg_grocery_orders_incremental.sql
│   │
│   └── intermediate/
│       └── int_grocery_orders_merged.sql
│
├── snapshots/
│   └── snap_grocery_orders.sql
│
├── tests/
│
├── dbt_project.yml
├── models/
│   └── sources.yml
│
└── README.md
```

---

# Pipeline Workflow

## 1️ Source Data Ingestion

The project uses two batches of CSV data.

### Batch 1 – Initial Load

- Initial transactional dataset.
- Contains **83 records**.
- Represents the initial grocery delivery order dataset.

### Batch 2 – Incremental Load

- Contains **24 incoming records**.
- Includes:
  - New orders
  - Existing orders with updated information

| Batch | Records |
|---|---:|
| Initial Batch | 83 |
| Incremental Batch | 24 |
| Total Incoming Records | 107 |

---

## 2️ Bronze Layer – Raw Data

The Bronze layer stores the ingested source data with minimal transformation.

### Responsibilities

- Ingest source CSV files.
- Preserve raw source data.
- Maintain separate processing for initial and incremental batches.
- Provide a raw data foundation for downstream processing.

**Principle:** Preserve source data before performing major transformations.

---

## 3️ Silver Layer – Data Cleaning and Transformation

The Silver layer processes raw data into a clean and standardized dataset.

### Data Processing

- Handle null values.
- Identify and handle duplicate records.
- Handle blank values and whitespace.
- Standardize column names and data types.
- Clean string columns.
- Validate records.
- Standardize date formats.
- Calculate derived columns.

### Date Standardization

The project handles multiple date formats and converts them into a standardized date format.

Examples of supported source formats:

- `dd-MM-yy`
- `dd-MM-yyyy`
- `MM/dd/yyyy`
- `M/d/yyyy`
- `yyyy-MM-dd`

The resulting date column is standardized to a proper DateType.

### Derived Business Metric

```text
Net Sales = (Quantity × Unit Price) − Discount
```

The Silver layer provides cleaned and standardized data for dbt transformations.

---

## 4️ dbt Staging Layer

The staging layer organizes cleaned data into structured models.

### Models

- `stg_grocery_orders_initial`
- `stg_grocery_orders_incremental`

These models prepare the Silver layer datasets for downstream transformations.

### Responsibilities

- Select required columns.
- Standardize the data structure.
- Prepare initial and incremental datasets.
- Establish dependencies between models.

---

## 5️ Intermediate Layer – Incremental Processing

The intermediate model combines initial data with incremental data using dbt incremental materialization.

### Model

`int_grocery_orders_merged`

### Configuration

```sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge'
) }}
```

### Processing Logic

**Initial Run:**

The initial staging dataset is loaded into the intermediate table.

**Subsequent Runs:**

The incremental staging dataset is processed using the MERGE strategy.

### Incremental Logic

```text
                 Incoming Data
                       │
                       ▼
                 Check order_id
                       │
           ┌───────────┴───────────┐
           │                       │
     Existing Order          New Order
           │                       │
           ▼                       ▼
      Update Record          Insert Record
```

### Benefits

- Avoids duplicate records.
- Inserts new orders.
- Updates existing orders.
- Processes only incremental data.
- Reduces unnecessary reprocessing.

---

## 6️ Historical Tracking – SCD Type 2

The project implements historical data tracking using **dbt Snapshots**.

### Snapshot Model

`snap_grocery_orders`

### Configuration

```sql
{% snapshot snap_grocery_orders %}

{{
    config(
        target_schema='snapshot',
        unique_key='order_id',
        strategy='check',
        check_cols=[
            'customer_id',
            'customer_name',
            'city',
            'product_name',
            'category',
            'quantity',
            'unit_price',
            'discount',
            'delivery_status',
            'net_sales'
        ]
    )
}}

SELECT *
FROM {{ ref('int_grocery_orders_merged') }}

{% endsnapshot %}
```

### SCD Type 2 Strategy

The snapshot detects changes in selected business columns.

When an existing order changes:

- The previous version is preserved.
- A new version is created.
- Historical validity is tracked.
- The latest version is identified as the current record.

### Historical Tracking

The snapshot tracks changes such as:

- Customer information
- City/location
- Product information
- Quantity
- Unit price
- Discount
- Delivery status
- Net sales

### Why SCD Type 2?

SCD Type 2 allows the business to analyze historical changes rather than simply overwriting previous values.

For example, if an order's city/location changes, the previous version remains available for historical analysis.

---

## 7️ Gold Layer – Dimensional Modeling

The Gold layer contains analytics-ready datasets designed for business reporting and analysis.

The dimensional model follows a **Star Schema**.

### Dimensions

| Dimension | Description |
|---|---|
| `dim_customer` | Customer information |
| `dim_city` | City and location information |
| `dim_category` | Product category information |
| `dim_date` | Calendar/date dimension |

### Fact Table

| Fact Table | Description |
|---|---|
| `fact_orders` | Order-level transactional metrics |

### Fact Table Measures

- Quantity
- Unit Price
- Discount
- Net Sales

### Star Schema

```text
               dim_customer
                    │
                    │
dim_city ───── fact_orders ───── dim_category
                    │
                    │
                 dim_date
```

The fact table connects to the dimension tables using surrogate keys.

---

## 8️ Gold KPI Tables

The project generates business KPI tables for analytical use.

###  Sales by Category

`kpi_sales_by_category`

Analyzes sales performance across grocery product categories.

Metrics:

- Total sales
- Total quantity sold
- Order count

###  Sales by City

`kpi_sales_by_city`

Analyzes sales performance across different cities.

Metrics:

- Total sales
- Total quantity
- Number of orders

###  Fulfillment Analytics

`kpi_fulfilment`

Analyzes grocery delivery fulfillment performance.

Metrics include:

- Order count by delivery status
- Fulfillment status distribution

###  Monthly Sales

`kpi_monthly_sales`

Analyzes sales trends over time.

Metrics:

- Monthly sales
- Monthly order volume
- Quantity sold

---

#  Pipeline Orchestration

The entire workflow is orchestrated using **Databricks Jobs**.

The job consists of multiple dependent tasks.

```text
Source Ingestion
       │
       ▼
Bronze Processing
       │
       ▼
Silver Processing
       │
       ▼
dbt Initial Models
       │
       ▼
Initial Snapshot
       │
       ▼
Incremental Processing
       │
       ▼
dbt Incremental MERGE
       │
       ▼
dbt Snapshot Refresh
       │
       ▼
Gold KPI Refresh
```

### Orchestration Features

- Task dependencies.
- Sequential execution.
- Automated pipeline execution.
- Centralized job monitoring.
- Failure visibility.
- Pipeline reruns.
- End-to-end workflow management.

---

# Pipeline Results

## Data Processing Results

| Metric | Result |
|---|---:|
| Initial Batch Records | 83 |
| Incremental Batch Records | 24 |
| New Orders | 21 |
| Changed Existing Orders | 3 |
| Final Unique Orders | 104 |
| Snapshot Total Records | 107 |
| Current Records | 104 |
| Historical Records | 3 |

### Data Flow

```text
83 Initial Orders
        +
24 Incremental Records
        │
        ▼
21 New Orders
3 Existing Orders Updated
        │
        ▼
104 Unique Orders
        │
        ▼
SCD Type 2 Snapshot
        │
        ▼
107 Snapshot Records
        │
        ├── 104 Current Records
        │
        └── 3 Historical Records
```

---

#  Validation and Testing

The pipeline was validated through multiple checks.

### Record Validation

- Initial record count verification.
- Incremental record count verification.
- New record identification.
- Existing record change detection.
- Unique order ID validation.

### Snapshot Validation

```text
Total Snapshot Records : 107
Distinct Order IDs     : 104
Current Records        : 104
Historical Records     : 3
```

### Idempotency Validation

The complete workflow was rerun to validate that:

- Existing orders were not duplicated.
- Incremental MERGE remained consistent.
- Snapshot history did not create unwanted duplicate historical versions.
- The final counts remained stable.

The successful rerun demonstrated the pipeline's idempotent behavior for the implemented scenario.

---

#  Key Data Engineering Concepts Demonstrated

- Medallion Architecture
- Batch Data Ingestion
- Incremental Data Processing
- PySpark Data Transformations
- Data Quality and Validation
- Delta Lake
- dbt Staging Models
- dbt Incremental Materialization
- MERGE Operations
- SCD Type 2
- dbt Snapshots
- Star Schema
- Fact and Dimension Modeling
- Surrogate Keys
- KPI Generation
- Workflow Orchestration
- Idempotency
- Git Version Control

---

#  How the Pipeline Works

1. Upload initial and incremental source CSV datasets.
2. Ingest source data into Bronze.
3. Clean and standardize the datasets in Silver using PySpark.
4. Build dbt staging models.
5. Load initial data into the intermediate model.
6. Process incremental records using dbt MERGE.
7. Run dbt snapshots to track historical changes.
8. Build Gold dimensions and fact tables.
9. Generate KPI tables.
10. Execute and monitor the workflow using Databricks Jobs.
11. Validate record counts and historical tracking.

---

#  Learning Outcomes

Through this project, I gained hands-on experience with:

- Building end-to-end data engineering pipelines.
- Implementing incremental data processing.
- Working with Databricks and PySpark.
- Understanding Delta Lake.
- Building dbt models.
- Implementing MERGE operations.
- Managing historical data using SCD Type 2.
- Designing dimensional data models.
- Building analytics-ready Gold datasets.
- Orchestrating pipelines using Databricks Jobs.
- Debugging real pipeline failures.
- Validating data consistency and idempotency.

---

#  Author

**Data Engineering Project**

Built using Databricks, PySpark, Delta Lake, dbt, and Databricks Jobs.

---

⭐ If you find this project interesting, feel free to explore the repository and its implementation.
