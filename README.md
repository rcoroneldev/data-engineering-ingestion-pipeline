# Globant Data Engineering Challenge — Challenge #1: Data Ingestion & API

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

## Design decisions

**Separate endpoints per table, not one generic endpoint.** Each table has
different validation needs — `hired_employees` requires referential checks
against `departments`/`jobs`, the other two don't. Separate endpoints keep
each request/response schema explicit and self-documenting in OpenAPI, and
easier to unit test individually. With only 3 tables, a generic
`/ingest/{table}` endpoint would trade that clarity for a small reduction in
duplication that isn't worth it here. Duplication is instead avoided at the
one layer where it matters: all three endpoints delegate to shared,
independently-tested functions in `app/crud.py`.

**Validation happens per-row, not per-batch.** The HTTP layer only enforces
the batch *size* (1–1000). Field-level rules (required fields, ISO-8601
datetime) and referential rules (`department_id`/`job_id` must exist) are
checked one record at a time inside `app/crud.py`. This is what lets a batch
of 1000 rows **partially succeed**: valid rows are inserted, invalid rows are
rejected and logged, and the response tells you exactly which rows failed and
why — rather than one bad row failing the whole request.

**Same validation code path for the migration script and the API.** Both
`scripts/migrate_historical_data.py` and the batch endpoints call the exact
same `crud.ingest_*` functions, so a row that would be rejected via the API
is rejected identically during the historical migration. The only difference
recorded is `source` (`"api"` vs `"migration_script"`) in the audit log.

**Logging mechanism.** Every rejected record is written to two places:
1. `logs/invalid_records.log` — plain-text, one JSON object per line
   (table, source, error, original row) — good for tailing/ops.
2. The `invalid_records` DB table — queryable via `GET /invalid_records`,
   good for building a dashboard or answering "how many bad rows came in
   today from the API vs. the migration".

**IDs are treated as natural (client-supplied) primary keys**, matching the
CSV data model, and duplicate IDs are rejected the same way any other
invalid row is (logged, not inserted) rather than silently overwritten.

**Restore modes.** `mode=replace` (default) wipes the table before loading
the backup — the safe default for disaster recovery. `mode=append` inserts
on top of existing data, skipping any row whose ID already exists, useful for
merging a backup back in without wiping recent writes.

## Not implemented / left as a next step

- API authentication (e.g. an API key or OAuth2 client-credentials layer) —
  noted as a "not mandatory but evaluated" item; the codebase is structured
  so a FastAPI dependency could be added to every route without touching the
  business logic in `crud.py`.
- Challenge #2 (SQL analysis endpoints) — separate scope from Challenge #1.

## Azure deployment (bonus track)

See **[AZURE.md](AZURE.md)** for the full Azure architecture (Data Factory,
Databricks medallion Bronze/Silver/Gold, Azure SQL, Key Vault, Monitor,
DevOps CI/CD) and how it maps onto this codebase.
