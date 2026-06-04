# 🏪 Retail Data Platform — Azure Data Engineering Pipeline

> A cloud-native, end-to-end Data Engineering solution for retail analytics built on Microsoft Azure, following the **Medallion Architecture** (Bronze / Silver / Gold).

---

## 📋 Table of Contents

- [Project Overview](#-project-overview)
- [Architecture](#-architecture)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Phases](#-phases)
  - [Phase 0 — Documentation](#phase-0--documentation-and-preliminary-study)
  - [Phase 1 — Data Sources](#phase-1--data-source-preparation)
  - [Phase 2 — Data Lake](#phase-2--data-lake-creation)
  - [Phase 3 — ADF Orchestration](#phase-3--orchestration-with-azure-data-factory)
  - [Phase 4 — Databricks Setup](#phase-4--databricks-setup)
  - [Phase 5 — Silver Layer](#phase-5--silver-layer-processing)
  - [Phase 6 — Gold Layer](#phase-6--gold-layer-processing)
  - [Phase 7 — Visualization](#phase-7--visualization)
- [Data Model](#-data-model)
- [Dashboard KPIs](#-dashboard-kpis)
- [Getting Started](#-getting-started)
- [Project Info](#-project-info)

---

## 📌 Project Overview

This project modernizes the decision-making infrastructure of a retail company by building a fully automated data pipeline on Azure. It enables the company to ingest, store, transform, and analyze data from multiple sources — from raw SQL tables to a Power BI dashboard — without manual intervention.

**Key capabilities:**
- Automated ingestion from SQL databases and REST APIs
- Structured Data Lake with 3-layer Medallion architecture
- Distributed data transformation with Apache Spark (PySpark)
- Business-ready analytics and interactive dashboards

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         DATA SOURCES                                │
│                                                                     │
│   ┌─────────────────┐          ┌──────────────────────────┐        │
│   │  Azure SQL DB   │          │  GitHub JSON API         │        │
│   │  - Products     │          │  - Customers             │        │
│   │  - Stores       │          └──────────────────────────┘        │
│   │  - Transactions │                                               │
│   └────────┬────────┘                         │                    │
└────────────┼─────────────────────────────────┼────────────────────┘
             │                                  │
             ▼                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│              AZURE DATA FACTORY (Orchestration)                     │
│                    4 × Copy Activity (→ Parquet)                    │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│           AZURE DATA LAKE STORAGE Gen2 (Medallion)                 │
│                                                                     │
│  🥉 BRONZE          🥈 SILVER              🥇 GOLD                  │
│  Raw Parquet   →   Cleaned Delta    →    Aggregated Delta          │
│  (as-is)           (joined, typed)        (KPIs, metrics)          │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    DATABRICKS (PySpark)                             │
│             Silver transformations + Gold aggregations             │
└──────────────────────────────┬──────────────────────────────────────┘
                               │
                               ▼
┌─────────────────────────────────────────────────────────────────────┐
│                    POWER BI DASHBOARD                               │
│         Sales by Date, Product, Category | KPIs | Trends           │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 🛠️ Tech Stack

| Service | Purpose |
|---|---|
| **Azure SQL Database** | Source system — structured retail data |
| **Azure Data Lake Storage Gen2** | Centralized storage with Medallion layers |
| **Azure Data Factory** | Pipeline orchestration & data ingestion |
| **Databricks Community Edition** | Distributed data processing (PySpark) |
| **Apache Spark / PySpark** | Data transformation engine |
| **Delta Lake** | Reliable storage format for Silver & Gold |
| **Parquet** | Columnar format for Bronze layer |
| **GitHub API (JSON)** | External customer data source |
| **Power BI Desktop** | Business intelligence & dashboards |
| **SQL** | Data definition and querying |

---

## 📁 Project Structure

```
retail-data-platform/
│
├── sql/
│   ├── create_tables.sql          # DDL: Products, Stores, Transactions
│   └── insert_data.sql            # Sample data inserts
│
├── adf/
│   └── pipeline_config.json       # ADF pipeline export (optional)
│
├── databricks/
│   ├── 01_mount_adls.py           # Mount ADLS to Databricks
│   ├── 02_silver_processing.py    # Bronze → Silver (clean, join, cast)
│   └── 03_gold_aggregations.py    # Silver → Gold (KPIs, aggregations)
│
├── powerbi/
│   └── retail_dashboard.pbix      # Power BI report file
│
├── data/
│   └── customers.json             # Sample customer data (GitHub source)
│
└── README.md
```

---

## 📐 Phases

### Phase 0 — Documentation and Preliminary Study

Study and document each Azure service before implementation:

- **Azure SQL Database** — definition, use cases, advantages, role in project
- **Azure Data Lake Storage** — functioning, storage hierarchy, containers, Medallion architecture
- **Azure Data Factory** — pipelines, linked services, datasets, Copy Activity, ETL/ELT patterns
- **Databricks Community Edition** — notebooks, distributed processing, Spark DataFrames

---

### Phase 1 — Data Source Preparation

**1. Create Azure SQL Database**

Create the following tables:

```sql
-- Products table
CREATE TABLE Products (
    product_id    INT PRIMARY KEY,
    product_name  VARCHAR(100),
    category      VARCHAR(50),
    price         DECIMAL(10, 2)
);

-- Stores table
CREATE TABLE Stores (
    store_id    INT PRIMARY KEY,
    store_name  VARCHAR(100),
    city        VARCHAR(50),
    region      VARCHAR(50)
);

-- Transactions table
CREATE TABLE Transactions (
    transaction_id  INT PRIMARY KEY,
    product_id      INT FOREIGN KEY REFERENCES Products(product_id),
    store_id        INT FOREIGN KEY REFERENCES Stores(store_id),
    quantity        INT,
    transaction_date DATE
);
```

**2. Insert sample data** into all three tables and verify.

**3. Add JSON API source** — host a `customers.json` file on GitHub (raw URL) as the 4th data source.

**Sources summary:**

| # | Source | Type |
|---|---|---|
| 1 | Products | Azure SQL |
| 2 | Stores | Azure SQL |
| 3 | Transactions | Azure SQL |
| 4 | Customers | GitHub JSON API |

---

### Phase 2 — Data Lake Creation

**4. Create a Storage Account**
- Enable **Hierarchical Namespace** (required for ADLS Gen2)

**5. Create a container** (e.g. `retail-datalake`)

**6. Create the Medallion folder structure:**

```
retail-datalake/
├── bronze/
│   ├── transaction/
│   ├── product/
│   ├── store/
│   └── customer/
├── silver/
└── gold/
```

---

### Phase 3 — Orchestration with Azure Data Factory

**7. Create an Azure Data Factory instance**

**8. Build an ingestion pipeline** with 4 Copy Activities:

| Activity | Source | Destination | Format |
|---|---|---|---|
| Copy Transactions | Azure SQL | `bronze/transaction/` | Parquet |
| Copy Products | Azure SQL | `bronze/product/` | Parquet |
| Copy Stores | Azure SQL | `bronze/store/` | Parquet |
| Copy Customers | GitHub JSON API | `bronze/customer/` | Parquet |

**9. Trigger and validate** — confirm all Parquet files appear in Bronze folders.

---

### Phase 4 — Databricks Setup

**10. Create a cluster and a notebook**

**11. Mount the Data Lake:**

```python
dbutils.fs.mount(
    source="wasbs://<container>@<storage_account>.blob.core.windows.net",
    mount_point="/mnt/retail",
    extra_configs={
        "fs.azure.account.key.<storage_account>.blob.core.windows.net":
        "<your_access_key>"
    }
)
```

**12. Verify the mount:**

```python
display(dbutils.fs.ls("/mnt/retail/bronze/"))
```

---

### Phase 5 — Silver Layer Processing

**13. Load Bronze DataFrames:**

```python
transactions_df = spark.read.parquet("/mnt/retail/bronze/transaction/")
products_df     = spark.read.parquet("/mnt/retail/bronze/product/")
stores_df       = spark.read.parquet("/mnt/retail/bronze/store/")
customers_df    = spark.read.parquet("/mnt/retail/bronze/customer/")
```

**14. Clean the data:**
- Cast columns to correct types
- Remove duplicates
- Handle nulls and quality checks

**15. Join the datasets:**

```python
silver_df = transactions_df \
    .join(products_df, "product_id") \
    .join(stores_df, "store_id")
```

**16. Add calculated indicator:**

```python
from pyspark.sql.functions import col

silver_df = silver_df.withColumn(
    "total_amount", col("quantity") * col("price")
)
```

**17. Save Silver as Delta:**

```python
silver_df.write.format("delta").mode("overwrite").save("/mnt/retail/silver/")
```

---

### Phase 6 — Gold Layer Processing

**18. Read Silver:**

```python
silver_df = spark.read.format("delta").load("/mnt/retail/silver/")
```

**19. Business aggregations:**

```python
from pyspark.sql.functions import sum, count, avg, round

gold_df = silver_df.groupBy("transaction_date", "category", "product_name") \
    .agg(
        sum("quantity").alias("total_quantity_sold"),
        round(sum("total_amount"), 2).alias("total_revenue"),
        count("transaction_id").alias("num_transactions"),
        round(avg("total_amount"), 2).alias("avg_transaction_value")
    )
```

**20. Save Gold as Delta:**

```python
gold_df.write.format("delta").mode("overwrite").save("/mnt/retail/gold/")
```

---

### Phase 7 — Visualization

**21. Export Gold to CSV:**

```python
gold_df.coalesce(1).write.option("header", True).csv("/mnt/retail/gold_export/")
```

**22. Import into Power BI Desktop** via "Get Data → Text/CSV"

**23. Build the dashboard** with the following visuals:

---

## 📊 Dashboard KPIs

| Visual | Description |
|---|---|
| **Sales by Date** | Line/bar chart of revenue over time |
| **Sales by Product** | Revenue breakdown per product |
| **Sales by Category** | Category-level performance |
| **Quantity Sold** | Total units sold (card KPI) |
| **Average Transaction Value** | Mean spend per transaction (card KPI) |
| **Top Stores** | Best performing store locations |

---

## 🚀 Getting Started

### Prerequisites

- Microsoft Azure account (free tier works)
- [Databricks Community Edition](https://community.cloud.databricks.com/) account
- [Power BI Desktop](https://powerbi.microsoft.com/desktop/) installed
- Basic knowledge of SQL and Python

### Quick Start

1. Clone this repository
2. Follow phases 0 → 7 in order
3. Use the SQL scripts in `/sql/` to set up your database
4. Use the Databricks notebooks in `/databricks/` for transformation steps
5. Open `retail_dashboard.pbix` in Power BI for the final dashboard

---

## 📅 Project Info

| Field | Details |
|---|---|
| **Type** | Individual project |
| **Duration** | 5 days |
| **Period** | 01/06/2026 → 05/06/2026 (17:00) |
| **Domain** | Retail / Data Engineering |
| **Architecture** | Medallion (Bronze / Silver / Gold) |
| **Cloud Provider** | Microsoft Azure |

---

> 💡 **Tip:** Complete Phase 0 documentation before touching any Azure service — understanding each component's role will save you hours of debugging later.
"# WEEK_19_Azure_Cloud" 
