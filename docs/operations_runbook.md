# ChronoStrata — Operations & Deployment Runbook

This runbook documents how to run, test, provision, and maintain **ChronoStrata** across local development and Azure Databricks production environments.

---

## 1. Local Development & End-to-End Execution

ChronoStrata runs locally on PySpark + Delta Lake with zero cloud dependencies using the bundled datasets in `data/sample/`:

- `data/sample/customers.csv` (15 records + header)
- `data/sample/orders.csv` (30 records + header)
- `data/sample/products.json` (12 records)

### Setup Environment

```bash
# Linux / macOS
source scripts/setup_env.sh dev
```

```powershell
# Windows PowerShell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e ".[dev]"
```

### Run the Full Pipeline Locally

```bash
# Clean run (Bronze -> Silver + Quarantine -> Quality Gate -> Gold)
python scripts/run_pipeline_local.py

# Preserve existing /tmp/lakehouse Delta tables (useful for testing SCD Type 2 incremental runs)
python scripts/run_pipeline_local.py --keep-data

# Bypass the Quality Gate during debugging
python scripts/run_pipeline_local.py --skip-quality-gate
```

Local Delta outputs are written under `/tmp/lakehouse/`:
- `/tmp/lakehouse/bronze/{customers,products,orders}`
- `/tmp/lakehouse/silver/{customers,products,orders}`
- `/tmp/lakehouse/quarantine/{customers_quarantine,products_quarantine,orders_quarantine}`
- `/tmp/lakehouse/gold/{dim_date,dim_customer,dim_product,fact_orders}`

---

## 2. Testing & Code Quality

Configuration is centralized in `pyproject.toml`:

| Tool | Scope | Threshold / Standard | Command |
|------|-------|----------------------|---------|
| `ruff` | `src/`, `tests/` | Line length `100`, Python `3.10` | `ruff check src/ tests/` |
| `black` | `src/`, `tests/` | Line length `100` | `black --check --diff src/ tests/` |
| `pytest` | `tests/` | `>= 80%` coverage on `src/` | `pytest tests/ --cov=src --cov-fail-under=80` |
| `pytest` (fast) | Unit tests only | Excludes `@pytest.mark.slow` | `pytest -m "not slow"` |
| `pytest` (e2e) | Full pipeline test | `tests/test_integration.py` | `pytest tests/test_integration.py -v` |

---

## 3. Cloud Infrastructure Provisioning (Terraform)

All Azure resources are defined in `infrastructure/terraform/main.tf`:

- **Resource Group**: `rg-<project_name>-<environment>`
- **ADLS Gen2 (`azurerm_storage_account`)**: `st<project_name><environment>` with hierarchical namespace (`is_hns_enabled = true`), container `lakehouse`, and pre-created `bronze/`, `silver/`, `gold/` directories
- **Azure Databricks Workspace**: `dbw-<project_name>-<environment>`
- **Azure Key Vault**: `kv-<project_name>-<environment>` (stores `storage-account-key` secret)
- **Azure Data Factory**: `adf-<project_name>-<environment>` with system-assigned managed identity

### Provisioning Steps

```bash
cd infrastructure/terraform
terraform init
terraform plan -var="environment=dev" -var="location=northeurope"
terraform apply -var="environment=dev" -var="location=northeurope"
```

> **Note:** `main.tf` uses an `azurerm` remote backend (`tfstate-rg` / `tfstatelakehouse` / `tfstate`). Ensure the state backend storage account exists before running `terraform init`, or override backend config for local state during initial bootstrap.

---

## 4. CI/CD Pipeline (Azure DevOps)

`infrastructure/azure-devops/pipeline.yml` triggers on pushes to `main` and `develop` (plus PRs to `main`) when changes touch `src/**`, `tests/**`, `notebooks/**`, or `config/**`:

1. **Lint (`Code Quality`)**: Installs `ruff` and `black`, runs `ruff check src/ tests/` and `black --check --diff src/ tests/`.
2. **Test (`Unit Tests`)**: Installs `requirements.txt`, executes `pytest tests/` with JUnit XML (`test-results/results.xml`) and Cobertura coverage (`coverage/coverage.xml`, `--cov-fail-under=80`).
3. **Build (`Build Artifacts`)**: Packages `src/**`, `notebooks/**`, `config/**`, `requirements.txt`, and `setup.py` into artifact `lakehouse-pipeline`.
4. **Deploy (`Deploy to Databricks`)**: Runs only on `refs/heads/main`, configures Databricks CLI using pipeline variables `DATABRICKS_HOST` and `DATABRICKS_TOKEN`, and imports `notebooks`, `src`, and `config` to `/Repos/lakehouse-project`.

---

## 5. Databricks Execution Sequence

Run notebooks in strict dependency order (or orchestrate via Azure Data Factory / Databricks Workflows):

1. `notebooks/01_bronze_ingestion.py` — Ingests landing CSV/JSON files into `bronze/` Delta tables with `_ingestion_timestamp`, `_source_file`, and `_batch_id`.
2. `notebooks/02_silver_transformation.py` — Cleans, casts types, deduplicates, computes derived columns, writes `silver/`, and routes rejected rows to `quarantine/`.
3. `notebooks/04_data_quality_checks.py` — Executes `DataQualityValidator` against `config/data_quality_rules.yaml` and referential integrity checks. **Raises `DataQualityError` on any `critical` failure, halting Gold.**
4. `notebooks/03_gold_star_schema.py` — Builds `dim_date` (`2023-01-01` to `2025-12-31`), applies SHA-256 SCD Type 2 merges to `dim_customer` and `dim_product`, and resolves surrogate keys into `fact_orders`.

---

## 6. Quarantine & SCD Type 2 Maintenance

### Inspecting Quarantined Records

```python
quarantined_orders = spark.read.format("delta").load("/tmp/lakehouse/quarantine/orders_quarantine")
quarantined_orders.select("order_id", "customer_id", "product_id", "quantity", "discount_pct", "_batch_id").show(truncate=False)
```

### Auditing SCD Type 2 History

```sql
-- View full version history for a customer
SELECT customer_key, customer_id, customer_segment, scd_start_date, scd_end_date, is_current, _scd_version
FROM delta.`/tmp/lakehouse/gold/dim_customer`
ORDER BY customer_id, _scd_version;
```

### Delta Table Housekeeping

Configured defaults in `config/pipeline_config.yaml`:
- `optimize_interval_hours: 24`
- `vacuum_retention_hours: 168` (7 days)
- Z-Order keys: `orders` (`order_date`, `customer_id`), `customers` (`customer_id`), `products` (`product_id`)
