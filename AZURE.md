# Azure Architecture (Bonus Track)

This document maps the challenge's local PoC onto the Azure architecture
shown in the diagram: **Data Ingestion → Data Processing → Data Storage →
Data Visualization**, plus cross-cutting DevOps/Key Vault/Monitor.

## Component mapping

| Diagram box | Azure service | What it does here |
|---|---|---|
| On-Premise (VM + SQL Server 2019) | — | Treated as reference only. The historical CSVs are used directly (as in the local PoC) rather than sourced live from an on-prem SQL Server, since simulating that source system is out of scope for this challenge. |
| Data Ingestion → Azure Data Factory | ADF | `infra/adf/pipeline_historical_ingestion.json` — copies CSVs from the `landing` Blob container into the Bronze layer, triggers the Databricks notebook, then calls the REST API to load Azure SQL. `infra/adf/trigger_new_csv_landing.json` fires this automatically when a new CSV lands (event-driven ingestion, no manual runs needed). |
| Data Ingestion → REST API Service | Azure Container Apps | The same FastAPI app from Challenge #1 (`app/main.py`), containerized (`Dockerfile.azure`) and deployed to Container Apps. Unchanged batch-ingestion logic — this is the piece that already existed. |
| Data Processing → Azure Databricks + Spark + Job Workflow | Azure Databricks | Two notebooks in `infra/databricks/`: `bronze_to_silver_gold.py` (transformation-only, assumes ingestion already happened elsewhere) and **`challenge1_full_solution.py`** — the complete Challenge #1 solution ported to PySpark/Delta Lake: historical migration, a Spark-native batch-ingestion function equivalent to the REST API (`ingest_batch()`, same 1–1000 row limit and validation rules), AVRO backup/restore, and the Gold-layer aggregates for Challenge #2. Run as an ADF Notebook Activity (a "Job Workflow"). |
| Data Storage → Azure Data Lake Gen2 (Bronze/Silver/Gold) | ADLS Gen2 | A separate storage account with hierarchical namespace enabled (required for Delta Lake), three containers: `bronze`, `silver`, `gold`. |
| Data Storage → Azure SQL Database | Azure SQL | `app/database.py` supports `mssql+pyodbc://...` via `DATABASE_URL` — same SQLAlchemy models, no code changes. Used as the serving layer the REST API and Power BI read from for row-level/OLTP-style access (vs. Gold, which is analytical). |
| Data Visualization → Power BI | Power BI | Connects directly to the Gold Delta tables (via the ADLS Gen2 connector) and/or Azure SQL Database. Not built in this repo — Power BI reports are authored in the Power BI Desktop app, out of scope for a code deliverable. |
| Azure DevOps | Azure DevOps Pipelines | `.azure-pipelines/azure-pipelines.yml` — test → build (`az acr build`) → deploy (`az containerapp update`) on every push to `main`. |
| Azure Key Vault | Key Vault | `infra/azure-deploy.sh` provisions a vault and stores the SQL admin password and storage connection string as secrets (RBAC-authorized). |
| Azure Monitor | Application Insights | `app/main.py` calls `configure_azure_monitor()` on startup when `APPLICATIONINSIGHTS_CONNECTION_STRING` is set — traces every request and the invalid-record rejection rate, no-op locally. |

## What changed in the codebase to support this

- **`app/storage_backend.py`** (new) — pluggable storage interface with
  `LocalFilesystemBackend` and `AzureBlobBackend` implementations.
  `app/backup.py` was refactored to go through this interface, so AVRO
  backup/restore works identically whether `STORAGE_BACKEND=local` (default,
  what Challenge #1's tests use) or `STORAGE_BACKEND=azure`.
- **`app/database.py`** — `DATABASE_URL` now documents the Azure SQL
  connection string form (`mssql+pyodbc://...`) alongside SQLite/Postgres.
  No SQLAlchemy model changes needed — Azure SQL is just another SQL
  backend.
- **`app/main.py`** — optional Application Insights wiring, inert unless
  `APPLICATIONINSIGHTS_CONNECTION_STRING` is set.
- **`Dockerfile.azure`** (new) — adds the ODBC Driver 18 for SQL Server
  (required by `pyodbc`/Azure SQL) on top of the base image; the local
  `Dockerfile`/`docker-compose.yml` from Challenge #1 are untouched.
- **`requirements-azure.txt`** (new) — `azure-storage-blob`, `azure-identity`,
  `pyodbc`, `azure-monitor-opentelemetry`, kept separate from the base
  `requirements.txt` so local/Docker Compose setups stay lightweight.

## Deploying

```bash
az login
export SQL_ADMIN_PASSWORD="<a strong password>"
./infra/azure-deploy.sh
```

Provisions, in order: resource group → ACR (+ builds `Dockerfile.azure`) →
Blob Storage (`landing`/`backups`/`logs`) → ADLS Gen2 (`bronze`/`silver`/`gold`)
→ Azure SQL (serverless, auto-pause) → Key Vault → Log Analytics →
Application Insights → Container Apps environment → the Container App itself
(with a system-assigned managed identity granted `Storage Blob Data
Contributor`, so no storage keys sit in app settings).

After that, import `infra/adf/*.json` into a Data Factory instance and
`infra/databricks/bronze_to_silver_gold.py` into a Databricks Repo to wire
up the processing side.

## Honest caveats

- `infra/azure-deploy.sh`, the ADF pipeline/trigger JSON, and the Databricks
  notebooks are written correctly against their respective APIs/schemas, but
  the **Azure-specific parts** (ADLS Gen2 paths, ADF triggers, Delta/AVRO
  I/O against real cloud storage) were **not run against live Azure
  resources** — this sandbox has no network access to `*.azure.com`/
  `*.windows.net`/Maven Central (where the Delta Lake jar lives). Treat
  those parts as a strong starting point, not a guarantee-free deployment.
- The **validation, batch-ingestion, backup/restore, and Gold-aggregation
  logic** in `challenge1_full_solution.py` WAS actually executed — with a
  local PySpark session, real Parquet in place of Delta/AVRO (both need
  jars unreachable from this sandbox; Databricks provides them natively) —
  against your real CSV files. Results matched the FastAPI/pydantic
  migration script exactly: 12/12 departments, 183/183 jobs, 1929/1999
  hired_employees valid (70 rejected), and the Gold quarter-pivot summed to
  exactly the 2021 valid-row count (1643), confirming no rows were lost or
  duplicated in the transforms.
