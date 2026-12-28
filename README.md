# Olist Data Lakehouse

A data pipeline built with **PySpark** on **Databricks**. It takes the Olist Brazilian e-commerce data through Bronze, Silver and Gold layers, ending in a star schema for BI reporting.

## Architecture

```text
CSV files  →  Bronze (raw)  →  Silver (clean)  →  Gold (star schema)  →  BI
```

| Layer | What it does | Tables |
|---|---|---|
| Bronze | Loads the CSV files as they are, and adds `source_file` and `loaded_at` | 9 |
| Silver | Sets data types, cleans text, flags bad values and checks keys | 8 |
| Gold | Builds dimension and fact tables | 9 |

## Gold model

**Dimensions:** `dim_customer`, `dim_product`, `dim_seller`, `dim_date`, `dim_geography`

| Fact table | One row per | Main columns |
|---|---|---|
| `fact_order_items` | order item | price, freight value, item total |
| `fact_orders` | order | order value, item count, approval days, delivery days, delay days, is late |
| `fact_payments` | payment | payment value, installments, type |
| `fact_reviews` | review and order | review score, response hours |

## Main Silver rules

- Dates are stored as timestamps and money as decimals.
- Orders are flagged for wrong status, wrong date order or a missing delivery date.
- City names are lowercased with accents removed, and states are uppercased.
- Product categories are translated to English, and a weight of 0 becomes null.
- Geolocation has one row per zip prefix, using the median coordinates.

## Project structure

```text
olist-data-lakehouse/
├── databricks.yaml      # Databricks bundle settings
├── main.py              # entry point
├── pyproject.toml       # Python dependencies
├── resources/           # one job file per layer
└── src/
    ├── bronz/           # ingestion
    ├── silver/          # cleaning
    └── gold/            # dimensions and facts
```

## Requirements

- A Databricks workspace with Unity Catalog and serverless compute
- VS Code with the Databricks extension
- Python 3.12
- The [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

## Setup

1. Clone the repo and open the folder in VS Code.
2. Upload the CSV files to a Unity Catalog volume.
3. Set `RAW_PATH` in `src/bronz/ingest.py` to your volume path.
4. Set `host` in `databricks.yaml` to your workspace address.
5. Connect using the Databricks extension.

## Run

Deploy the bundle, then run the jobs in this order:

1. `olist_data_bronz_job`
2. `olist_data_silver_job`
3. `olist_data_gold_job`

With the Databricks CLI:

```bash
databricks bundle deploy -t dev
databricks bundle run olist_data_bronz_job -t dev
databricks bundle run olist_data_silver_job -t dev
databricks bundle run olist_data_gold_job -t dev
```

## Possible improvements

- Add unit tests for the transformations
- Load new data incrementally instead of overwriting the tables
- Chain the three jobs so they run automatically
- Build a BI dashboard on the Gold tables