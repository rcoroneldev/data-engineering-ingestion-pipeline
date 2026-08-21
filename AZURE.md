# Azure Architecture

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