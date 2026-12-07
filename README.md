<div align="center">

```text
   ______ __                             _____  __               __
  / ____// /_   _____ ____   ____   ____/ ___/ / /_ _____ ____ _/ /_ ____ _
 / /    / __ \ / ___// __ \ / __ \ / __ \__ \ / __// ___// __ `/ __// __ `/
/ /___ / / / // /   / /_/ // / / // /_/ /__/ // /_ / /   / /_/ / /_ / /_/ /
\____//_/ /_//_/    \____//_/ /_/ \____/____/ \__//_/    \__,_/\__/ \__,_/
```

### **Time-Aware, Quality-Gated Medallion Lakehouse on Azure Databricks**

*Bronze immutability · Quarantine isolation · Fail-closed Quality Gate · SHA-256 SCD Type 2 Star Schema*

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-3776AB?style=for-the-badge&logo=python&logoColor=white)](pyproject.toml)
[![PySpark 3.5](https://img.shields.io/badge/PySpark-3.5.1-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)](requirements.txt)
[![Delta Lake 3.1](https://img.shields.io/badge/Delta%20Lake-3.1.0-00ADD8?style=for-the-badge&logo=databricks&logoColor=white)](requirements.txt)
[![Terraform](https://img.shields.io/badge/IaC-Terraform-7B42BC?style=for-the-badge&logo=terraform&logoColor=white)](infrastructure/terraform/main.tf)
[![Azure DevOps](https://img.shields.io/badge/CI%2FCD-Azure%20DevOps-0078D7?style=for-the-badge&logo=azuredevops&logoColor=white)](infrastructure/azure-devops/pipeline.yml)
[![Coverage Gate](https://img.shields.io/badge/Coverage-%E2%89%A580%25-16A34A?style=for-the-badge&logo=pytest&logoColor=white)](pyproject.toml)

[System Design](#-system-design-diagram) · [Star Schema & SCD2](#-gold-star-schema--scd-type-2) · [Quality Gate](#-the-quality-gate) · [Run Locally](#-zero-cloud-local-quickstart) · [Cloud & CI/CD](#-azure-provisioning--cicd) · [Docs](#-documentation-index)

</div>

---

## Why **ChronoStrata**?

Most lakehouse templates stop at *"read CSV, write Parquet."* **ChronoStrata** treats data engineering like systems engineering — combining **geological data strata** (Bronze → Silver → Gold) with **temporal truth** (Delta ACID tables + SHA-256 Slowly Changing Dimension Type 2).

| Engineering Pillar | How ChronoStrata Enforces It | Source of Truth |
| :--- | :--- | :--- |
| **1. Zero Silent Drops** | Corrupt or malformed records never vanish in `.dropna()`. Silver isolates every invalid row into append-only Delta quarantine tables (`*_quarantine`). | [`src/transformations/silver.py`](src/transformations/silver.py) |
| **2. Fail-Closed Quality Gate** | Between Silver and Gold sits `DataQualityValidator`. Any `critical` rule violation raises `DataQualityError` and halts downstream Star Schema builds. | [`src/data_quality/validators.py`](src/data_quality/validators.py) |
| **3. Deterministic Time-Travel** | `dim_customer` and `dim_product` detect attribute drift via 256-bit SHA-2 hashes, expiring old versions and opening new active rows without losing point-in-time history. | [`src/models/scd_type2.py`](src/models/scd_type2.py) |
| **4. Dual-Runtime Parity** | The exact same transformation and validation modules execute both on **Azure Databricks** notebooks and on a **zero-cloud local Spark + Delta** runner. | [`scripts/run_pipeline_local.py`](scripts/run_pipeline_local.py) |

---

## System Design Diagram

```mermaid
flowchart TB
    subgraph SRC["1. Source Systems"]
        CSV1["customers.csv (CSV)"]
        JSON1["products.json (JSON)"]
        CSV2["orders.csv (CSV)"]
    end

    subgraph ORCH["2. Compute & Orchestration"]
        ADF["Azure Data Factory / Databricks Jobs"]
        LOCAL["Local Spark + Delta Runner (scripts/run_pipeline_local.py)"]
    end

    subgraph LAKE["3. Storage Layer (ADLS Gen2 / Local Delta)"]
        subgraph BRONZE["Stratum 1: Bronze (Append-Only Delta)"]
            B1["Schema-Enforced Ingestion (CUSTOMERS / PRODUCTS / ORDERS)"]
            B2["Lineage Stamp (_ingestion_timestamp, _source_file, _batch_id)"]
            B1 --> B2
        end

        subgraph SILVER["Stratum 2: Silver (Cleaned Delta)"]
            S1["Trim, Type Cast & Standardization"]
            S2["Window Deduplication by Business Key"]
            S3["Derived Metrics (full_name, profit_margin, gross_revenue, net_revenue)"]
            S1 --> S2 --> S3
        end

        QUAR[("Quarantine Vault (*_quarantine Delta)")]

        subgraph GATE["Stratum 3: Fail-Closed Quality Gate"]
            G1["Table Rules (not_null, unique, regex, in_set, greater_than, between, dates)"]
            G2["Cross-Table Referential Integrity (left_anti joins)"]
            G3{"Critical Failure?"}
            G1 --> G3
            G2 --> G3
        end

        subgraph GOLD["Stratum 4: Gold Star Schema"]
            D1["dim_date (2023-2025 Calendar + Fiscal)"]
            D2["dim_customer (SCD Type 2 via SHA-256)"]
            D3["dim_product (SCD Type 2 via SHA-256)"]
            F1["fact_orders (Surrogate Keys & Revenue)"]
            D1 --> F1
            D2 --> F1
            D3 --> F1
        end
    end

    HALT["Raise DataQualityError (Pipeline Halted)"]

    subgraph PLATFORM["4. Platform Governance, IaC & Delivery"]
        TF["Terraform IaC (RG, ADLS Gen2, Databricks, Key Vault, ADF)"]
        CICD["Azure DevOps CI/CD (Lint -> Test >=80% Cov -> Build -> Deploy)"]
    end

    CSV1 & JSON1 & CSV2 --> ADF
    CSV1 & JSON1 & CSV2 --> LOCAL
    ADF & LOCAL --> B1
    B2 --> S1
    S1 -- "Invalid Rows" --> QUAR
    S3 --> G1 & G2
    G3 -- "PASS" --> D1 & D2 & D3
    G3 -- "FAIL" --> HALT
    TF -. "Provisions" .-> LAKE
    CICD -. "Deploys src, notebooks, config" .-> ADF
```

---

## Inside the Four Strata

<details>
<summary><strong>Stratum 1 — Bronze Ingestion</strong> (<code>01_bronze_ingestion.py</code> · <code>src/transformations/bronze.py</code>)</summary>

- Reads raw CSV (`customers`, `orders`) and JSON (`products`) with explicit `StructType` schemas (`CUSTOMERS_SCHEMA`, `ORDERS_SCHEMA`, `PRODUCTS_SCHEMA`) and `inferSchema=false`.
- Preserves raw payload fidelity — zero business filtering or mutation.
- Stamps every record with three lineage columns via `add_metadata_columns()`:
  - `_ingestion_timestamp` (Spark `current_timestamp()`)
  - `_source_file` (logical source identifier)
  - `_batch_id` (`YYYYMMDD_HHMMSS` UTC batch stamp)

</details>

<details>
<summary><strong>Stratum 2 — Silver Cleansing &amp; Quarantine Vault</strong> (<code>02_silver_transformation.py</code> · <code>src/transformations/silver.py</code>)</summary>

- **Standardization & Casting**: Trims all string columns, parses dates (`yyyy-MM-dd`), casts numerics, init-caps `segment`, and lowercases `order_status`.
- **Derived Business Columns**:
  - `customers`: `full_name`
  - `products`: `profit_margin = round((unit_price - cost_price) / unit_price, 4)`
  - `orders`: `gross_revenue = round(quantity * unit_price, 2)` and `net_revenue = round(quantity * unit_price * (1 - coalesce(discount_pct, 0.0)), 2)`
  - All Silver tables: `_processed_timestamp`
- **Quarantine Routing**: Invalid records are diverted to append-only Delta tables (`customers_quarantine`, `products_quarantine`, `orders_quarantine`) rather than dropped:
  - `customers`: null `customer_id`, `email`, or `registration_date`
  - `products`: null `product_id`, `name`, or `unit_price`, or `unit_price <= 0`
  - `orders`: null `order_id`, `customer_id`, `product_id`, or `order_date`, `quantity <= 0`, or `discount_pct` outside `[0.0, 1.0]`
- **Window Deduplication**: Keeps latest `registration_date` per `customer_id`, latest `launch_date` per `product_id`, and deduplicates `orders` on `order_id`.

</details>

<details>
<summary><strong>Stratum 3 — Fail-Closed Data Quality Gate</strong> (<code>04_data_quality_checks.py</code> · <code>src/data_quality/validators.py</code>)</summary>

- Driven declaratively by [`config/data_quality_rules.yaml`](config/data_quality_rules.yaml).
- Evaluates single-table checks (`not_null`, `unique`, `regex`, `in_set`, `greater_than`, `between`, `valid_date`, `date_not_future`) and cross-table left-anti join checks (`check_referential_integrity`).
- Outputs structured `ValidationResult` summaries and raises `DataQualityError` in `assert_critical_passed()` if any `critical`-severity rule reports `failed_rows > 0`.

</details>

<details>
<summary><strong>Stratum 4 — Gold Dimensional Warehouse</strong> (<code>03_gold_star_schema.py</code> · <code>src/transformations/gold.py</code>)</summary>

- Generates calendar dimension `dim_date` covering `2023-01-01` through `2025-12-31` (including July-start `fiscal_year` and `fiscal_quarter`).
- Tracks historical changes on `dim_customer` and `dim_product` via `apply_scd_type2()`.
- Resolves active surrogate keys (`customer_key`, `product_key`) and `date_key` (`yyyyMMdd`) to construct transactional `fact_orders`.

</details>

---

## Gold Star Schema & SCD Type 2

```mermaid
erDiagram
    dim_date {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int week_of_year
        int day_of_week
        boolean is_weekend
        int fiscal_year
        int fiscal_quarter
        string year_month
    }

    dim_customer {
        bigint customer_key PK
        string customer_id BK
        string customer_name
        string email
        string phone
        string customer_segment
        string region
        string city
        string country
        date registration_date
        date scd_start_date
        date scd_end_date
        boolean is_current
        int _scd_version
    }

    dim_product {
        bigint product_key PK
        string product_id BK
        string product_name
        string product_category
        string product_subcategory
        string brand
        double list_price
        double cost_price
        double profit_margin
        date launch_date
        boolean is_active
        date scd_start_date
        date scd_end_date
        boolean is_current
        int _scd_version
    }

    fact_orders {
        bigint order_key PK
        string order_id
        int date_key FK
        bigint customer_key FK
        bigint product_key FK
        date order_date
        int quantity
        double unit_price
        double discount_pct
        double gross_revenue
        double net_revenue
        string payment_method
        string order_status
        string shipping_country
    }

    dim_date ||--o{ fact_orders : "date_key"
    dim_customer ||--o{ fact_orders : "customer_key"
    dim_product ||--o{ fact_orders : "product_key"
```

### How SHA-256 Change Detection Works (`src/models/scd_type2.py`)

`generate_hash_key()` concatenates tracked columns with `||` (substituting `__NULL__` for nulls) and computes `sha2(..., 256)`. On merge:

| Event | Old Record Action | New Record Action | Tracked Columns |
| :--- | :--- | :--- | :--- |
| **Unchanged** (`src._hash_key == tgt._hash_key`) | Retained untouched | Ignored | **Customers**: `customer_name`, `email`, `phone`, `customer_segment`, `region`, `city`, `country` |
| **Attribute Drift** (`src._hash_key != tgt._hash_key`) | `scd_end_date = current_date`, `is_current = false` | Inserted with new surrogate key, `scd_end_date = 9999-12-31`, `is_current = true` | **Products**: `product_name`, `product_category`, `product_subcategory`, `brand`, `list_price`, `cost_price`, `is_active` |
| **New Business Key** | — | Inserted with `is_current = true`, `_scd_version = 1` | — |

---

## The Quality Gate

Rules are defined in [`config/data_quality_rules.yaml`](config/data_quality_rules.yaml) and enforced by [`DataQualityValidator`](src/data_quality/validators.py):

| Domain | Rule Name | Check Type | Severity | Gate Behavior |
| :--- | :--- | :--- | :--- | :--- |
| **Customers** | `customer_id_not_null`, `customer_id_unique`, `registration_date_not_future` | `not_null`, `unique`, `date_not_future` | `critical` | **Blocks Gold** |
| **Customers** | `email_format_valid`, `segment_in_valid_set` | `regex`, `in_set` (`Standard`, `Premium`, `Enterprise`) | `warning` | Logs alert |
| **Products** | `product_id_not_null`, `unit_price_positive`, `category_not_null` | `not_null`, `greater_than` (`0`) | `critical` | **Blocks Gold** |
| **Products** | `cost_less_than_price` | `column_a_less_than_b` *(YAML spec)* | `warning` | Logs alert |
| **Orders** | `order_id_not_null`, `customer_id_not_null`, `product_id_not_null`, `quantity_positive`, `discount_in_range`, `order_date_valid` | `not_null`, `greater_than`, `between` (`0.0..1.0`), `valid_date` | `critical` | **Blocks Gold** |
| **Orders** | `order_status_valid` | `in_set` (`pending`, `shipped`, `completed`, `cancelled`, `returned`) | `warning` | Logs alert |
| **Cross-Table** | `orders_customer_exists`, `orders_product_exists` | `referential_integrity` (`left_anti` join) | `critical` | **Blocks Gold** |
| **Freshness** | `orders_data_fresh` | `freshness` *(YAML spec, `max_age_hours: 48`)* | `warning` | Logs alert |

> **Implementation note:** `DataQualityValidator._run_check()` dispatches `not_null`, `unique`, `regex`, `in_set`, `greater_than`, `between`, `valid_date`, and `date_not_future`, while `check_referential_integrity()` handles cross-table orphan checks. `column_a_less_than_b` and `freshness` are declared in `config/data_quality_rules.yaml` as config rules and will log an unknown-check warning if passed directly to `validate_table()`.

---

## Zero-Cloud Local Quickstart

Run the entire Bronze → Silver → Quarantine → Quality Gate → Gold Star Schema pipeline locally on PySpark + Delta Lake using the bundled sample datasets (`data/sample/customers.csv`, `products.json`, `orders.csv`) — **no Azure subscription required**.

### 1. Create Environment & Install Dependencies

```bash
# Linux / macOS (sets dev env vars & installs editable package + dev tools)
source scripts/setup_env.sh dev
```

```powershell
# Windows PowerShell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e ".[dev]"
```

### 2. Execute the Local Pipeline

```bash
# Full clean run: cleans /tmp/lakehouse, runs all 4 stages, prints Gold Star Schema summary & SQL query
python scripts/run_pipeline_local.py

# Incremental run: preserve existing Delta tables (useful for observing SCD Type 2 behavior)
python scripts/run_pipeline_local.py --keep-data

# Debug mode: bypass DataQualityError gate
python scripts/run_pipeline_local.py --skip-quality-gate
```

### 3. Run Linting & Test Suite

```bash
# Lint & format verification (configured in pyproject.toml, line-length=100)
ruff check src/ tests/
black --check --diff src/ tests/

# Full test suite with >=80% coverage gate
pytest tests/ --cov=src --cov-fail-under=80

# Fast unit tests only (skip integration tests marked @pytest.mark.slow)
pytest -m "not slow"

# End-to-end integration test only
pytest tests/test_integration.py -v
```

---

## Azure Provisioning & CI/CD

### Infrastructure as Code (`infrastructure/terraform/main.tf`)

Terraform provisions the full Azure stack for `dev`, `staging`, or `prod`:
- **Resource Group** (`rg-lakehouse-<env>`)
- **ADLS Gen2** (`stlakehouse<env>`) with hierarchical namespace enabled + `lakehouse` container (`bronze/`, `silver/`, `gold/`)
- **Azure Databricks Workspace** (`dbw-lakehouse-<env>`)
- **Azure Key Vault** (`kv-lakehouse-<env>`) storing `storage-account-key`
- **Azure Data Factory** (`adf-lakehouse-<env>`) with system-assigned identity

```bash
cd infrastructure/terraform
terraform init
terraform plan -var="environment=dev" -var="location=northeurope"
terraform apply -var="environment=dev" -var="location=northeurope"
```

### 4-Stage Azure DevOps Pipeline (`infrastructure/azure-devops/pipeline.yml`)

```mermaid
flowchart LR
    L["1. Lint (ruff + black)"] --> T["2. Test (pytest + JUnit + >=80% cov)"]
    T --> B["3. Build (src, notebooks, config)"]
    B --> D["4. Deploy on main (Databricks CLI)"]
```

Production notebook execution sequence on Databricks:
1. `notebooks/01_bronze_ingestion.py`
2. `notebooks/02_silver_transformation.py`
3. `notebooks/04_data_quality_checks.py` *(Quality Gate — must pass before Gold)*
4. `notebooks/03_gold_star_schema.py`

---

## Repository Map

```text
chronostrata/
├── pyproject.toml                         # Project metadata, ruff, black, pytest, coverage (>=80%)
├── requirements.txt                       # Runtime, testing, and Azure SDK dependencies
├── setup.py                               # Setuptools package definition (chronostrata)
├── config/
│   ├── pipeline_config.yaml               # ADLS Gen2 & local paths, Delta settings, SCD2 & Spark config
│   └── data_quality_rules.yaml            # Declarative critical/warning rules & referential checks
├── data/
│   └── sample/                            # Bundled sample inputs for local & integration testing
│       ├── customers.csv                  # 15 sample customer rows (+ header)
│       ├── orders.csv                     # 30 sample order rows (+ header)
│       └── products.json                  # 12 sample product records
├── docs/
│   ├── data_dictionary.md                 # Layer-by-layer schema & transformation catalog
│   └── operations_runbook.md              # Local, Terraform, Azure DevOps, & SCD2 maintenance guide
├── infrastructure/
│   ├── azure-devops/
│   │   └── pipeline.yml                   # 4-stage CI/CD pipeline (Lint -> Test -> Build -> Deploy)
│   └── terraform/
│       └── main.tf                        # ADLS Gen2, Databricks, Key Vault, and Data Factory IaC
├── notebooks/
│   ├── 01_bronze_ingestion.py             # Databricks Bronze ingestion entry point
│   ├── 02_silver_transformation.py        # Databricks Silver cleaning & quarantine entry point
│   ├── 03_gold_star_schema.py             # Databricks Gold Star Schema & SCD2 entry point
│   └── 04_data_quality_checks.py          # Databricks Quality Gate entry point
├── scripts/
│   ├── run_pipeline_local.py              # Local end-to-end Spark + Delta Lake runner
│   └── setup_env.sh                       # Virtualenv & environment variable bootstrap script
├── src/
│   ├── data_quality/
│   │   └── validators.py                  # DataQualityValidator, ValidationResult, DataQualityError
│   ├── models/
│   │   ├── scd_type2.py                   # SHA-256 hash change detection & SCD Type 2 merge engine
│   │   └── star_schema.py                 # dim_date, dim_customer, dim_product, fact_orders builders
│   ├── transformations/
│   │   ├── bronze.py                      # Schema-enforced CSV/JSON ingestion + lineage metadata
│   │   ├── silver.py                      # Cleaning, casting, deduplication, derived metrics, quarantine
│   │   └── gold.py                        # Star schema orchestration & Delta table writes
│   └── utils/
│       └── helpers.py                     # YAML env-var config loader, structured logging, Spark session
└── tests/
    ├── conftest.py                        # Session SparkSession (Delta enabled) & sample fixtures
    ├── test_data_quality.py               # Unit tests for rule checks, reports, & critical gate
    ├── test_integration.py                # @pytest.mark.slow end-to-end Bronze -> Gold test
    ├── test_scd.py                        # Unit tests for SHA-256 hashing & SCD Type 2 merges
    └── test_transformations.py            # Unit tests for Bronze, Silver, quarantine, & Gold builders
```

---

## Documentation Index

| Document | Purpose |
| :--- | :--- |
| [Data Dictionary](docs/data_dictionary.md) | Complete column-level reference for Bronze, Silver, Quarantine, and Gold Star Schema tables |
| [Operations Runbook](docs/operations_runbook.md) | Step-by-step local execution, Terraform bootstrap, CI/CD variables, and SCD2/Quarantine auditing |
| [Pipeline Config](config/pipeline_config.yaml) | Storage paths, Delta optimize/vacuum retention, Z-Order columns, and Spark tuning |
| [Quality Rules Config](config/data_quality_rules.yaml) | Declarative validation rules, severity thresholds, and cross-table integrity specs |
