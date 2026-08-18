"""
Globant Data Engineering Challenge - Challenge #1: Data Ingestion & API

Design decision - separate endpoints per table (vs. one generic endpoint):
  Each table has different validation rules (e.g. hired_employees needs
  referential checks against departments/jobs; departments/jobs don't).
  Separate endpoints keep each request/response schema explicit and
  self-documenting in OpenAPI (/docs), which is easier to consume for API
  clients and easier to unit test. A generic endpoint would need a
  table-name parameter and runtime schema dispatch, trading clarity for a
  small reduction in code duplication - not worth it at this scale (3
  tables). The three ingest_* functions in app/crud.py already avoid
  duplication where it actually matters (shared validation/logging logic).
"""
from contextlib import asynccontextmanager
import os

from fastapi import FastAPI, Depends, HTTPException
from sqlalchemy.orm import Session

from app import schemas, crud, backup
from app.database import get_db, init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    _configure_azure_monitor()
    init_db()
    yield


def _configure_azure_monitor():
    """
    Wires the app into Azure Monitor / Application Insights (the "Azure
    Monitor" box in the architecture) when APPLICATIONINSIGHTS_CONNECTION_STRING
    is set. No-op locally/in Docker Compose, so this never affects the base
    Challenge #1 setup - it only activates in the Azure deployment.
    """
    conn_str = os.getenv("APPLICATIONINSIGHTS_CONNECTION_STRING")
    if not conn_str:
        return
    try:
        from azure.monitor.opentelemetry import configure_azure_monitor
        configure_azure_monitor(connection_string=conn_str)
    except ImportError:
        # azure-monitor-opentelemetry not installed - only present when
        # requirements-azure.txt was installed (see Dockerfile.azure).
        pass


app = FastAPI(
    title="Globant Data Engineering Challenge API",
    description="Data ingestion API for departments, jobs and hired_employees",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health", tags=["meta"])
def health():
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# Batch ingestion endpoints (Requirement 2 & 3)
# ---------------------------------------------------------------------------

@app.post("/departments/batch", response_model=schemas.BatchResult, tags=["ingestion"])
def ingest_departments(batch: schemas.BatchDepartments, db: Session = Depends(get_db)):
    rows = batch.records
    return crud.ingest_departments(db, rows, source="api")


@app.post("/jobs/batch", response_model=schemas.BatchResult, tags=["ingestion"])
def ingest_jobs(batch: schemas.BatchJobs, db: Session = Depends(get_db)):
    rows = batch.records
    return crud.ingest_jobs(db, rows, source="api")


@app.post("/hired_employees/batch", response_model=schemas.BatchResult, tags=["ingestion"])
def ingest_hired_employees(batch: schemas.BatchHiredEmployees, db: Session = Depends(get_db)):
    rows = batch.records
    return crud.ingest_hired_employees(db, rows, source="api")


# ---------------------------------------------------------------------------
# Read endpoints (handy for verifying ingestion / demoing the API)
# ---------------------------------------------------------------------------

@app.get("/departments", tags=["read"])
def list_departments(db: Session = Depends(get_db)):
    from app.models import Department
    return db.query(Department).all()


@app.get("/jobs", tags=["read"])
def list_jobs(db: Session = Depends(get_db)):
    from app.models import Job
    return db.query(Job).all()


@app.get("/hired_employees", tags=["read"])
def list_hired_employees(db: Session = Depends(get_db)):
    from app.models import HiredEmployee
    return db.query(HiredEmployee).all()


@app.get("/invalid_records", tags=["read"])
def list_invalid_records(db: Session = Depends(get_db)):
    from app.models import InvalidRecord
    return db.query(InvalidRecord).order_by(InvalidRecord.id.desc()).limit(200).all()


# ---------------------------------------------------------------------------
# Backup / Restore endpoints (Requirement 4 & 5)
# ---------------------------------------------------------------------------

_VALID_TABLES = {"departments", "jobs", "hired_employees"}


@app.post("/backup/{table}", tags=["backup"])
def create_backup(table: str, db: Session = Depends(get_db)):
    if table not in _VALID_TABLES:
        raise HTTPException(status_code=404, detail=f"Unknown table '{table}'")
    location = backup.backup_table(db, table)
    return {"table": table, "location": location}


@app.post("/backup", tags=["backup"])
def create_backup_all(db: Session = Depends(get_db)):
    return backup.backup_all_tables(db)


@app.post("/restore/{table}", tags=["backup"])
def restore_from_backup(table: str, mode: str = "replace", db: Session = Depends(get_db)):
    if table not in _VALID_TABLES:
        raise HTTPException(status_code=404, detail=f"Unknown table '{table}'")
    try:
        restored = backup.restore_table(db, table, mode=mode)
    except FileNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    return {"table": table, "rows_restored": restored, "mode": mode}
