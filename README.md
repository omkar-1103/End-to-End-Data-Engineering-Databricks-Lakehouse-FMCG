<div align="center">

# 🏭 End-to-End Data Engineering Project
### **Databricks Lakehouse — FMCG Domain**

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](https://databricks.com)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-003366?style=for-the-badge&logo=delta&logoColor=white)](https://delta.io)
[![AWS S3](https://img.shields.io/badge/AWS_S3-569A31?style=for-the-badge&logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![Power BI](https://img.shields.io/badge/Power_BI-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](https://powerbi.microsoft.com)
[![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://python.org)
[![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](https://spark.apache.org/docs/latest/api/python/)
[![SQL](https://img.shields.io/badge/SQL-4479A1?style=for-the-badge&logo=postgresql&logoColor=white)](#)

---

*A production-grade data lakehouse pipeline built on **Databricks** using the **Medallion Architecture** (Bronze → Silver → Gold) for an FMCG company. Ingests raw CSV data from **AWS S3**, cleans and transforms it through layered Delta tables, and delivers business-ready analytics through **Power BI**.*

</div>

---

## 📑 Table of Contents

- [🎯 Project Overview](#-project-overview)
- [🏗️ Architecture](#️-architecture)
- [🔧 Tech Stack](#-tech-stack)
- [📂 Project Structure](#-project-structure)
- [📊 Data Sources](#-data-sources)
- [🔄 Pipeline Stages](#-pipeline-stages)
  - [🟤 Bronze Layer — Raw Ingestion](#-bronze-layer--raw-ingestion)
  - [⚪ Silver Layer — Cleaned & Validated](#-silver-layer--cleaned--validated)
  - [🟡 Gold Layer — Business Aggregations](#-gold-layer--business-aggregations)
- [⚡ AutoLoader — Streaming Ingestion](#-autoloader--streaming-ingestion)
- [📈 Power BI Dashboard](#-power-bi-dashboard)
- [🧹 Data Quality & Cleaning](#-data-quality--cleaning)
- [🚀 Getting Started](#-getting-started)
- [📌 Key Highlights](#-key-highlights)
- [📬 Contact](#-contact)

---

## 🎯 Project Overview

This project simulates a **real-world FMCG (Fast-Moving Consumer Goods)** data engineering pipeline using Databricks Lakehouse. It covers the full lifecycle of data:

```
📥 Ingest  →  🧹 Clean  →  🔄 Transform  →  📊 Analyze  →  📈 Visualize
```

| Feature | Details |
|---------|---------|
| **Domain** | FMCG (Fast-Moving Consumer Goods) |
| **Architecture** | Medallion (Bronze → Silver → Gold) |
| **Storage** | AWS S3 + Delta Lake |
| **Compute** | Databricks (Apache Spark) |
| **Catalog** | Unity Catalog (`hui`) |
| **Visualization** | Power BI Dashboard |
| **Data Volume** | 100,000+ order records across 2 years |
| **Streaming** | AutoLoader for incremental ingestion |

---

## 🏗️ Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│                        DATABRICKS LAKEHOUSE PLATFORM                        │
│                                                                              │
│  ┌────────────┐     ┌─────────────┐     ┌────────────┐     ┌─────────────┐  │
│  │   AWS S3    │────▶│   🟤 BRONZE  │────▶│  ⚪ SILVER  │────▶│  🟡 GOLD    │  │
│  │  Raw CSVs   │     │  Raw Delta   │     │  Cleaned   │     │  Revenue    │  │
│  │             │     │  Tables      │     │  Delta     │     │  Fact Table │  │
│  └─────┬──────┘     └─────────────┘     └────────────┘     └──────┬──────┘  │
│        │                                                           │         │
│        │  ┌───────────────┐                                       │         │
│        └──│  AutoLoader    │  (Streaming CSV Ingestion)            │         │
│           │  cloudFiles    │                                       │         │
│           └───────────────┘                                       │         │
│                                                                    │         │
│  ┌──────────────────────────┐              ┌──────────────────────┘         │
│  │  Unity Catalog (hui)     │              ▼                                │
│  │  ├── bronze.*            │     ┌─────────────────┐                      │
│  │  ├── silver.*            │     │   📊 POWER BI    │                      │
│  │  └── gold.*              │     │   Dashboard      │                      │
│  └──────────────────────────┘     └─────────────────┘                      │
└──────────────────────────────────────────────────────────────────────────────┘
```

### 🔄 Data Flow Diagram

```mermaid
flowchart LR
    subgraph Sources["📥 Data Sources"]
        S1[("☁️ AWS S3\ncustomers.csv")]
        S2[("☁️ AWS S3\nproducts.csv")]
        S3[("☁️ AWS S3\ngross_price.csv")]
        S4[("☁️ AWS S3\n2_years_orders.csv")]
        S5[("☁️ AWS S3\norders_daily/")]
    end

    subgraph Bronze["🟤 Bronze Layer"]
        B1["customers"]
        B2["products"]
        B3["gross_price"]
        B4["orders"]
    end

    subgraph Silver["⚪ Silver Layer"]
        SV1["customers_clean"]
        SV2["products_clean"]
        SV3["gross_price_clean"]
        SV4["orders_clean"]
        SV5["bad_orders 🚫"]
    end

    subgraph Gold["🟡 Gold Layer"]
        G1["revenue_fact"]
    end

    subgraph BI["📊 Analytics"]
        PBI["Power BI Dashboard"]
    end

    S1 --> B1
    S2 --> B2
    S3 --> B3
    S4 --> B4
    S5 -->|AutoLoader| B4

    B1 --> SV1
    B2 --> SV2
    B3 --> SV3
    B4 --> SV4
    B4 --> SV5

    SV1 --> G1
    SV2 --> G1
    SV3 --> G1
    SV4 --> G1

    G1 --> PBI

    style Bronze fill:#CD7F32,color:#fff
    style Silver fill:#C0C0C0,color:#000
    style Gold fill:#FFD700,color:#000
    style BI fill:#F2C811,color:#000
```

---

## 🔧 Tech Stack

<table>
<tr>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Databricks-FF3621?style=flat-square&logo=databricks&logoColor=white" /><br/>
<b>Databricks</b><br/>
<sub>Lakehouse Platform</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Spark-E25A1C?style=flat-square&logo=apachespark&logoColor=white" /><br/>
<b>Apache Spark</b><br/>
<sub>Compute Engine</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Delta_Lake-003366?style=flat-square&logo=delta&logoColor=white" /><br/>
<b>Delta Lake</b><br/>
<sub>Storage Format</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-AWS_S3-569A31?style=flat-square&logo=amazons3&logoColor=white" /><br/>
<b>AWS S3</b><br/>
<sub>Raw Data Store</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Power_BI-F2C811?style=flat-square&logo=powerbi&logoColor=black" /><br/>
<b>Power BI</b><br/>
<sub>Dashboarding</sub>
</td>
</tr>
<tr>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Python-3776AB?style=flat-square&logo=python&logoColor=white" /><br/>
<b>Python</b><br/>
<sub>Scripting</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-PySpark-E25A1C?style=flat-square&logo=apachespark&logoColor=white" /><br/>
<b>PySpark</b><br/>
<sub>Data Processing</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-SQL-4479A1?style=flat-square&logo=postgresql&logoColor=white" /><br/>
<b>SQL</b><br/>
<sub>Catalog Setup</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-Unity_Catalog-FF3621?style=flat-square&logo=databricks&logoColor=white" /><br/>
<b>Unity Catalog</b><br/>
<sub>Data Governance</sub>
</td>
<td align="center" width="120">
<img src="https://img.shields.io/badge/-AutoLoader-FF3621?style=flat-square&logo=databricks&logoColor=white" /><br/>
<b>AutoLoader</b><br/>
<sub>Streaming Ingest</sub>
</td>
</tr>
</table>

---

## 📂 Project Structure

```
📦 End-to-End Data Engineering Project (Databricks Lakehouse – FMCG Domain)
│
├── 📁 Code/                                  # Databricks Notebooks
│   ├── 📓 steup_catlog.ipynb                 # Unity Catalog & Schema Setup
│   ├── 📓 utilities.ipynb                    # Shared Variables & Config
│   ├── 📓 01_Bronze_Load.ipynb               # 🟤 Raw Data Ingestion
│   ├── 📓 02_Silver_Customers_Clean.ipynb     # ⚪ Customer Data Cleaning
│   ├── 📓 03_Silver_Products_Clean.ipynb      # ⚪ Product Data Cleaning
│   ├── 📓 04_Silver_GrossPrice_Clean.ipynb    # ⚪ Pricing Data Cleaning
│   ├── 📓 05_Silver_Orders_Clean.ipynb        # ⚪ Order Data Cleaning & Validation
│   ├── 📓 06_Gold_Revenue_Model.ipynb         # 🟡 Revenue Fact Table
│   └── 📓 AutoLoader.ipynb                   # ⚡ Streaming Incremental Ingestion
│
├── 📄 customers.csv                          # Raw Customer Master Data
├── 📄 products.csv                           # Raw Product Catalog
├── 📄 gross_price.csv                        # Quarterly Price List
├── 📄 2_years_orders.csv                     # Historical Orders (100K+ records)
├── 📄 orders_2026_02_13.csv                  # Incremental Daily Orders
├── 📄 orders_2026_02_18.csv                  # Incremental Daily Orders
├── 📊 HUI DashBoard.pbix                    # Power BI Dashboard
└── 📄 README.md                              # You are here! 👈
```

---

## 📊 Data Sources

### 1️⃣ Customers (`customers.csv`)
| Column | Description | Example |
|--------|-------------|---------|
| `customer_id` | Unique customer ID | C001 |
| `customer` | Company / Platform name | BigBasket, DMart |
| `market` | Geographic market | India, Mumbai |
| `platform` | Online / Offline | Online |
| `channel` | Sales channel | Ecommerce, Retail, QuickCommerce |

> **15 customers** spanning e-commerce giants (Amazon, Flipkart), quick-commerce (Zepto, Blinkit), and offline retail (DMart, Spencer's)

### 2️⃣ Products (`products.csv`)
| Column | Description | Example |
|--------|-------------|---------|
| `product_name` | Product display name | Surf Excel Matic |
| `product_id` | Unique product ID | P001 |
| `category` | Product category | Home Care, Personal Care |

> **11 FMCG products** across 5 categories: Home Care, Personal Care, Oral Care, Health Drink, Beverage

### 3️⃣ Gross Price (`gross_price.csv`)
| Column | Description | Example |
|--------|-------------|---------|
| `product_id` | Product reference | P001 |
| `price_date` | Quarter start date | 2024-01-01 |
| `gross_price` | Unit price (₹) | 480.00 |

> **Quarterly pricing** for all products over 2 years (2024–2025)

### 4️⃣ Orders (`2_years_orders.csv`)
| Column | Description | Example |
|--------|-------------|---------|
| `order_id` | Unique order ID | O100000 |
| `order_placement_date` | Order date | 2025-10-16 |
| `customer_id` | Customer reference | C002 |
| `product_id` | Product reference | P001 |
| `order_qty` | Quantity ordered | 28 |

> **100,000+ orders** spanning Jan 2024 — Dec 2025, including intentional dirty data for quality handling

---

## 🔄 Pipeline Stages

### 🟤 Bronze Layer — Raw Ingestion

**Notebook:** `01_Bronze_Load.ipynb`

The Bronze layer ingests raw CSV files from **AWS S3** into Delta tables **as-is** — no transformations applied.

```python
# S3 Paths
customers_path = "s3://hui-company-raw-data/customers.csv"
products_path  = "s3://hui-company-raw-data/products.csv"
orders_path    = "s3://hui-company-raw-data/2_years_orders.csv"
price_path     = "s3://hui-company-raw-data/gross_price.csv"

# Write to Bronze Delta Tables
customers_raw.write.format("delta").mode("overwrite").saveAsTable("hui.bronze.customers")
products_raw.write.format("delta").mode("overwrite").saveAsTable("hui.bronze.products")
orders_raw.write.format("delta").mode("overwrite").saveAsTable("hui.bronze.orders")
price_raw.write.format("delta").mode("overwrite").saveAsTable("hui.bronze.gross_price")
```

| Source File | Bronze Table | Records |
|-------------|-------------|---------|
| `customers.csv` | `hui.bronze.customers` | 15 |
| `products.csv` | `hui.bronze.products` | 14 |
| `gross_price.csv` | `hui.bronze.gross_price` | 89 |
| `2_years_orders.csv` | `hui.bronze.orders` | 100,001 |

---

### ⚪ Silver Layer — Cleaned & Validated

The Silver layer applies **data quality rules**, **deduplication**, **null handling**, **standardization**, and **FK validation**.

<details>
<summary>📋 <b>02 — Silver Customers Clean</b> (click to expand)</summary>

**Notebook:** `02_Silver_Customers_Clean.ipynb`

**Transformations Applied:**
| Rule | Logic |
|------|-------|
| Trim whitespace | `trim(col("customer"))` on all string columns |
| Standardize casing | `initcap()` for market, platform, channel |
| Handle nulls | Replace NULL customer → `"Unknown"`, NULL channel → `"Unknown"` |
| Deduplication | `dropDuplicates()` to remove exact duplicate rows |

```python
customers_clean = (
    customers
    .withColumn("customer", trim(col("customer")))
    .withColumn("market", initcap(trim(col("market"))))
    .withColumn("platform", initcap(trim(col("platform"))))
    .withColumn("channel", initcap(trim(col("channel"))))
    .withColumn("customer", when(col("customer").isNull(), "Unknown").otherwise(col("customer")))
    .withColumn("channel", when(col("channel").isNull(), "Unknown").otherwise(col("channel")))
    .dropDuplicates()
)
```

**Dirty Data Caught:**
- `C010` — trailing space in `"DMart "` → trimmed
- `C011` — lowercase `"india"` → `"India"`
- `C012` — missing customer name → `"Unknown"`
- `C013` — typo `"Onlne"` → fixed via `initcap`
- `C014` — missing channel → `"Unknown"`

</details>

<details>
<summary>📋 <b>03 — Silver Products Clean</b> (click to expand)</summary>

**Notebook:** `03_Silver_Products_Clean.ipynb`

**Transformations Applied:**
| Rule | Logic |
|------|-------|
| Trim whitespace | `trim()` on product_name |
| Standardize casing | `initcap()` for category |
| Category mapping | `"Skincare"` → `"Personal Care"`, `"Oral care"` → `"Oral Care"` |
| Deduplication | `dropDuplicates(["product_id"])` — remove duplicate product IDs |

```python
products_clean = (
    products
    .withColumn("product_name", trim(col("product_name")))
    .withColumn("category", initcap(trim(col("category"))))
    .withColumn("category",
        when(col("category") == "Skincare", "Personal Care")
        .otherwise(col("category"))
    )
    .dropDuplicates(["product_id"])
)
```

**Dirty Data Caught:**
- `P012` — duplicate `"Lux Jasmine Soap"` with same product → deduplicated  
- `P006` — duplicate with different category `"Skincare"` → normalized to `"Personal Care"`
- `P013` — `"Oral care"` (lowercase) → `"Oral Care"`

</details>

<details>
<summary>📋 <b>04 — Silver Gross Price Clean</b> (click to expand)</summary>

**Notebook:** `04_Silver_GrossPrice_Clean.ipynb`

**Transformations Applied:**
| Rule | Logic |
|------|-------|
| Date parsing | `try_to_date()` for safe conversion |
| Remove invalid dates | Filter out rows where `price_date IS NULL` |
| Remove null prices | Filter `gross_price IS NOT NULL` |
| FK validation | Inner join with `silver.products` to remove invalid `product_id` |

```python
price_clean = (
    price
    .withColumn("price_date", expr("try_to_date(price_date, 'yyyy-MM-dd')"))
    .filter(col("price_date").isNotNull())
    .filter(col("gross_price").isNotNull())
)
# Remove invalid product_ids
price_clean = price_clean.join(products.select("product_id"), "product_id", "inner")
```

**Dirty Data Caught:**
- `P003, 2025-13-01` — invalid month `13` → filtered out
- `P001, 2025-04-01` — missing `gross_price` → filtered out
- `P999` — orphan product ID not in products table → filtered out

</details>

<details>
<summary>📋 <b>05 — Silver Orders Clean</b> (click to expand)</summary>

**Notebook:** `05_Silver_Orders_Clean.ipynb`

**Transformations Applied (5 Steps):**

| Step | Rule | Logic |
|------|------|-------|
| 1️⃣ | Safe date conversion | `try_to_timestamp()` → cast to date |
| 2️⃣ | Separate bad records | Null dates, `qty ≤ 0`, null product_id → `silver.bad_orders` |
| 3️⃣ | Clean valid records | Filter valid dates, positive qty, non-null product_id |
| 4️⃣ | FK validation | Inner join with `silver.customers` & `silver.products` |
| 5️⃣ | Write to Silver | Save as `hui.silver.orders` |

```python
# Bad records quarantined separately
bad_orders = orders_parsed.filter(
    (col("order_placement_date").isNull()) |
    (col("order_qty") <= 0) |
    (col("product_id").isNull())
)
bad_orders.write.format("delta").mode("overwrite").saveAsTable("hui.silver.bad_orders")

# Clean records with FK validation
orders_clean = (
    orders_parsed
    .filter(col("order_placement_date").isNotNull())
    .filter(col("order_qty") > 0)
    .join(customers.select("customer_id"), "customer_id", "inner")
    .join(products.select("product_id"), "product_id", "inner")
)
```

**Dirty Data Caught:**
- Orders with `qty = 0` (e.g., O100006, O100135) → quarantined to `bad_orders`
- Orders with invalid `customer_id` `C999` → filtered via FK join
- Any malformed dates → safely handled by `try_to_timestamp()`

</details>

---

### 🟡 Gold Layer — Business Aggregations

**Notebook:** `06_Gold_Revenue_Model.ipynb`

The Gold layer creates a **star-schema revenue fact table** by joining orders with the latest applicable price.

```
┌─────────────────────────────────────────────────────┐
│              🟡 gold.revenue_fact                    │
├─────────────────────────────────────────────────────┤
│  order_id  │  order_date  │  customer_id            │
│  product_id│  order_qty   │  gross_price             │
│  revenue   │  order_year  │  order_month             │
│  ─── Enriched with ───                               │
│  product_name │ category  │ customer                 │
│  market    │  platform    │  channel                  │
└─────────────────────────────────────────────────────┘
```

**Key Logic — Latest Price Matching:**

```python
# Join orders with prices (price_date <= order_date)
joined_df = orders.join(
    prices,
    (col("o.product_id") == col("p.product_id")) &
    (col("p.price_date") <= col("o.order_placement_date")),
    "left"
)

# Window function: pick the LATEST price before or on order date
window_spec = Window.partitionBy("o.order_id").orderBy(col("p.price_date").desc())
latest_price_df = joined_df.withColumn("rn", row_number().over(window_spec)).filter(col("rn") == 1)

# Calculate Revenue
fact_df = fact_df.withColumn("revenue", col("order_qty") * col("gross_price"))
```

**Output:** `hui.gold.revenue_fact` — partitioned by `order_year` for query performance

---

## ⚡ AutoLoader — Streaming Ingestion

**Notebook:** `AutoLoader.ipynb`

The AutoLoader uses Databricks **Structured Streaming** with `cloudFiles` format to incrementally ingest new order CSVs as they land in S3.

```python
orders_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", "s3://hui-company-raw-data/schema/orders/")
    .option("header", "true")
    .schema(orders_schema)
    .load("s3://hui-company-raw-data/orders_daily/")
)

orders_stream.writeStream
    .format("delta")
    .option("checkpointLocation", "s3://hui-company-raw-data/checkpoints/orders/")
    .outputMode("append")
    .trigger(availableNow=True)
    .toTable("hui.bronze.orders")
```

| Feature | Details |
|---------|---------|
| **Format** | `cloudFiles` (Databricks AutoLoader) |
| **Source** | `s3://hui-company-raw-data/orders_daily/` |
| **Trigger** | `availableNow=True` (process all pending, then stop) |
| **Mode** | `append` — adds new records without overwriting |
| **Checkpoint** | S3-based checkpointing for exactly-once delivery |
| **Schema** | Explicit schema enforcement (order_id, date, customer, product, qty) |

---

## 📈 Power BI Dashboard

The **HUI Dashboard** (`HUI DashBoard.pbix`) connects directly to the **Gold layer** (`hui.gold.revenue_fact`) to provide interactive business analytics:

| Metric | Description |
|--------|-------------|
| 💰 **Total Revenue** | Revenue = `order_qty × gross_price` |
| 📅 **Revenue by Year/Month** | Time-series trend analysis |
| 🏪 **Revenue by Channel** | Ecommerce vs Retail vs QuickCommerce vs Wholesale |
| 📦 **Revenue by Product Category** | Home Care, Personal Care, Oral Care, etc. |
| 🏢 **Revenue by Customer** | Top customers by revenue contribution |
| 🌍 **Revenue by Market** | Geographic revenue distribution |

---

## 🧹 Data Quality & Cleaning

This project intentionally includes **dirty data** to demonstrate real-world data engineering challenges:

| Issue Type | Example | How It's Handled |
|-----------|---------|------------------|
| 🔤 **Trailing Whitespace** | `"DMart "` | `trim()` |
| 🔡 **Inconsistent Casing** | `"india"`, `"Onlne"`, `"Oral care"` | `initcap()`, explicit mapping |
| ❌ **Null Values** | Missing customer name, missing channel | Default to `"Unknown"` |
| 📅 **Invalid Dates** | `2025-13-01` (month 13) | `try_to_date()` → filtered |
| 💰 **Missing Prices** | Null `gross_price` | Filtered out |
| 🔢 **Zero Quantity** | `order_qty = 0` | Quarantined to `bad_orders` |
| 🔗 **Orphan FK** | `C999`, `P999` (non-existent IDs) | Inner join validation |
| 📋 **Duplicate Records** | Duplicate products/customers | `dropDuplicates()` |
| 🏷️ **Category Inconsistency** | `"Skincare"` vs `"Personal Care"` | Explicit mapping |

---

## 🚀 Getting Started

### Prerequisites

| Requirement | Details |
|-------------|---------|
| **Databricks Workspace** | Community Edition or higher |
| **AWS Account** | S3 bucket for raw data storage |
| **Power BI Desktop** | For dashboard visualization |
| **Unity Catalog** | Enabled on Databricks workspace |

### Setup Steps

```
Step 1 ─── Upload raw CSV files to S3 bucket
              └── s3://hui-company-raw-data/

Step 2 ─── Import notebooks into Databricks workspace
              └── Code/*.ipynb

Step 3 ─── Run notebooks in order:
              ├── steup_catlog.ipynb          → Create catalog & schemas
              ├── 01_Bronze_Load.ipynb        → Ingest raw data
              ├── 02_Silver_Customers_Clean   → Clean customers
              ├── 03_Silver_Products_Clean    → Clean products
              ├── 04_Silver_GrossPrice_Clean  → Clean prices
              ├── 05_Silver_Orders_Clean      → Clean & validate orders
              └── 06_Gold_Revenue_Model       → Build revenue fact table

Step 4 ─── (Optional) Set up AutoLoader for streaming ingestion
              └── AutoLoader.ipynb

Step 5 ─── Connect Power BI to gold.revenue_fact
              └── Open HUI DashBoard.pbix
```

### ⚙️ Unity Catalog Setup

```sql
-- Create Catalog
CREATE CATALOG IF NOT EXISTS hui;
USE CATALOG hui;

-- Create Schemas (Medallion Layers)
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
```

---

## 📌 Key Highlights

<table>
<tr>
<td>

### ✅ Production Patterns
- 🏗️ **Medallion Architecture** (Bronze/Silver/Gold)
- 🔒 **Unity Catalog** for data governance
- 📦 **Delta Lake** for ACID transactions
- ⚡ **AutoLoader** for streaming ingestion
- 🏷️ **Partition by year** for Gold table performance

</td>
<td>

### ✅ Data Quality
- 🧹 Null handling with defaults
- 🔗 Foreign key validation
- 📋 Deduplication strategies
- 📅 Safe date parsing
- 🚫 Bad record quarantine (`bad_orders`)

</td>
</tr>
<tr>
<td>

### ✅ Real-World Simulation
- 🏭 FMCG domain with 11 products
- 🏪 Multi-channel distribution
- 📊 100K+ order records
- 📈 Quarterly pricing model
- 🔄 Incremental daily order files

</td>
<td>

### ✅ Business Intelligence
- 📊 Power BI connected dashboard
- 💰 Revenue = Qty × Latest Price
- 🪟 Window functions for price matching
- 🌟 Star-schema fact table design
- 📅 Time-partitioned for analytics

</td>
</tr>
</table>

---

## 🧾 Notebook Execution Order

```mermaid
graph TD
    A["📓 steup_catlog.ipynb\n🔧 Create Catalog & Schemas"] --> B["📓 utilities.ipynb\n📋 Define Variables"]
    B --> C["📓 01_Bronze_Load.ipynb\n🟤 Ingest Raw CSVs → Delta"]
    C --> D["📓 02_Silver_Customers_Clean.ipynb\n⚪ Clean Customers"]
    C --> E["📓 03_Silver_Products_Clean.ipynb\n⚪ Clean Products"]
    D --> F["📓 04_Silver_GrossPrice_Clean.ipynb\n⚪ Clean Prices"]
    E --> F
    D --> G["📓 05_Silver_Orders_Clean.ipynb\n⚪ Clean & Validate Orders"]
    E --> G
    F --> H["📓 06_Gold_Revenue_Model.ipynb\n🟡 Build Revenue Fact Table"]
    G --> H
    H --> I["📊 Power BI Dashboard"]

    J["📓 AutoLoader.ipynb\n⚡ Streaming Ingest"] -->|"Incremental"| C

    style A fill:#4A90D9,color:#fff
    style B fill:#7B8D8E,color:#fff
    style C fill:#CD7F32,color:#fff
    style D fill:#C0C0C0,color:#000
    style E fill:#C0C0C0,color:#000
    style F fill:#C0C0C0,color:#000
    style G fill:#C0C0C0,color:#000
    style H fill:#FFD700,color:#000
    style I fill:#F2C811,color:#000
    style J fill:#FF6B35,color:#fff
```

---

## 📬 Contact

<div align="center">

If you have any questions, feedback, or suggestions, feel free to reach out!

⭐ **Star this repo** if you found it useful!

---

*Built with ❤️ using Databricks, Delta Lake, and Apache Spark*

</div>
