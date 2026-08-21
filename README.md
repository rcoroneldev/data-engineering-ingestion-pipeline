# Globant Data Engineering Challenge : Data Ingestion & API

A proof of concept that migrates historical CSV data into a SQL database and
exposes a REST API for ongoing batch ingestion, validation, and AVRO
backup/restore.

## Stack

- **Python 3.11**, **FastAPI** (REST API + auto OpenAPI docs at `/docs`)
- **SQLAlchemy** ORM over a **SQL database** — SQLite by default (zero setup),
  swappable to PostgreSQL via `DATABASE_URL` (see `docker-compose.yml`) with
  no code changes
- **Pydantic v2** for field-level validation (required fields, ISO-8601 dates)
- **fastavro** for AVRO backup/restore
- **pytest** + FastAPI's `TestClient` for automated tests

## Project layout

```
app/
  database.py         SQLAlchemy engine/session (SQLite by default, or DATABASE_URL)
  models.py            Department, Job, HiredEmployee, InvalidRecord (audit table)
  schemas.py            Pydantic validation rules (required fields, ISO datetime, batch size)
  crud.py                Shared per-row validation + insert logic (used by API AND migration script)
  logging_config.py    File logger for rejected records
  backup.py              AVRO export / import
  main.py                 FastAPI app & endpoints
scripts/
  migrate_historical_data.py   Loads data/*.csv into the DB (Requirement 1)
data/                          Sample CSV files (with intentionally invalid rows)
tests/                         pytest suite (13 tests, API-level, via TestClient)
```

## Quickstart (local, SQLite)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

# 1. Historical Data Migration (Requirement 1)
python -m scripts.migrate_historical_data          # reads ./data/*.csv by default
python -m scripts.migrate_historical_data --data-dir /path/to/other/csvs

# 2. Run the API
uvicorn app.main:app --reload
# -> Swagger UI at http://localhost:8000/docs
```

## Quickstart (Docker, PostgreSQL)

```bash
docker compose up --build
# API on http://localhost:8000, Postgres on localhost:5432
# to also run the historical migration inside the container:
docker compose exec api python -m scripts.migrate_historical_data
```

## Running the tests

```bash
pytest tests/ -v
```
13 tests cover: valid ingestion, each validation rule (missing field, bad
datetime, unknown `department_id`/`job_id`), batch-size limits (0 and >1000),
partial-success batches, AVRO backup/restore round-trip, and the invalid
records audit log.

## API summary

| Endpoint | Purpose |
|---|---|
| `POST /departments/batch` | Batch-insert departments (1–1000 rows) |
| `POST /jobs/batch` | Batch-insert jobs (1–1000 rows) |
| `POST /hired_employees/batch` | Batch-insert hired employees (1–1000 rows) |
| `GET /departments` \| `/jobs` \| `/hired_employees` | List current table contents |
| `GET /invalid_records` | Audit trail of rejected rows (table, error, source, timestamp) |
| `POST /backup/{table}` | Export a table to `backups/{table}.avro` |
| `POST /backup` | Export all three tables |
| `POST /restore/{table}?mode=replace\|append` | Restore a table from its AVRO backup |

Example batch request:
```bash
curl -X POST http://localhost:8000/hired_employees/batch \
  -H "Content-Type: application/json" \
  -d '{"records": [
        {"id": 4535, "name": "Marcelo Gonzalez", "datetime": "2021-07-27T16:02:08Z", "department_id": 1, "job_id": 2}
      ]}'
```
Response includes per-batch counts and, for any rejected rows, the row and the reason:
```json
{"table": "hired_employees", "received": 1, "inserted": 1, "rejected": 0, "errors": []}
```
## Azure deployment 

### Diseño de Arquitectura de Solución

![Diseño de arquitectura de solución](docs/architecture-design.png)

Este es el diseño original que guió la implementación: ingesta desde un
origen on-premise (VM + SQL Server 2019) vía Azure Data Factory, hacia
Data Storage (Data Lake Gen2 con capas Bronze/Silver/Gold + Azure SQL
Database), procesado con Azure Databricks + Spark, y visualizado con
Power BI — con Azure DevOps, Key Vault, y Monitor como servicios
transversales.

![Arquitectura de solución final](docs/azure-architecture-final.svg)

See **[AZURE.md](AZURE.md)** for the full component-by-component mapping,
**[DEPLOY_STEP_BY_STEP.md](DEPLOY_STEP_BY_STEP.md)** for the first-time CLI
deployment walkthrough, and **[infra/onprem-vm/README.md](infra/onprem-vm/README.md)**
for the deferred on-premise SQL Server 2019 source.
