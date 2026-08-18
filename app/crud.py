"""
Shared validation + insertion logic.

Reused by BOTH:
  - the REST API batch endpoints (app/main.py)
  - the historical CSV migration script (scripts/migrate_historical_data.py)

so validation behaves identically no matter how data enters the system.
"""
from pydantic import ValidationError
from sqlalchemy.orm import Session

from app import models, schemas
from app.logging_config import log_invalid_record


def _reject(table: str, raw: dict, error: str, source: str, db: Session, errors: list):
    """Log a rejected record to the file log + DB audit table, and record it
    in the in-memory `errors` list returned to the API caller."""
    log_invalid_record(table, raw, error, source=source)
    db.add(models.InvalidRecord(table_name=table, raw_data=str(raw), error=error, source=source))
    errors.append({"row": raw, "error": error})


def ingest_departments(db: Session, rows: list[dict], source: str = "api") -> schemas.BatchResult:
    inserted, errors = 0, []
    for raw in rows:
        try:
            rec = schemas.DepartmentIn(**raw)
        except ValidationError as e:
            _reject("departments", raw, _flatten(e), source, db, errors)
            continue
        if db.get(models.Department, rec.id) is not None:
            _reject("departments", raw, f"id {rec.id} already exists", source, db, errors)
            continue
        db.add(models.Department(id=rec.id, department=rec.department))
        inserted += 1
    db.commit()
    return schemas.BatchResult(table="departments", received=len(rows), inserted=inserted,
                                rejected=len(errors), errors=errors)


def ingest_jobs(db: Session, rows: list[dict], source: str = "api") -> schemas.BatchResult:
    inserted, errors = 0, []
    for raw in rows:
        try:
            rec = schemas.JobIn(**raw)
        except ValidationError as e:
            _reject("jobs", raw, _flatten(e), source, db, errors)
            continue
        if db.get(models.Job, rec.id) is not None:
            _reject("jobs", raw, f"id {rec.id} already exists", source, db, errors)
            continue
        db.add(models.Job(id=rec.id, job=rec.job))
        inserted += 1
    db.commit()
    return schemas.BatchResult(table="jobs", received=len(rows), inserted=inserted,
                                rejected=len(errors), errors=errors)


def ingest_hired_employees(db: Session, rows: list[dict], source: str = "api") -> schemas.BatchResult:
    inserted, errors = 0, []
    for raw in rows:
        try:
            rec = schemas.HiredEmployeeIn(**raw)
        except ValidationError as e:
            _reject("hired_employees", raw, _flatten(e), source, db, errors)
            continue

        # Referential integrity: department_id / job_id must exist.
        if db.get(models.Department, rec.department_id) is None:
            _reject("hired_employees", raw,
                     f"department_id {rec.department_id} does not exist in departments table",
                     source, db, errors)
            continue
        if db.get(models.Job, rec.job_id) is None:
            _reject("hired_employees", raw,
                     f"job_id {rec.job_id} does not exist in jobs table",
                     source, db, errors)
            continue
        if db.get(models.HiredEmployee, rec.id) is not None:
            _reject("hired_employees", raw, f"id {rec.id} already exists", source, db, errors)
            continue

        db.add(models.HiredEmployee(
            id=rec.id, name=rec.name, datetime=rec.datetime,
            department_id=rec.department_id, job_id=rec.job_id,
        ))
        inserted += 1
    db.commit()
    return schemas.BatchResult(table="hired_employees", received=len(rows), inserted=inserted,
                                rejected=len(errors), errors=errors)


def _flatten(e: ValidationError) -> str:
    """Turn a pydantic ValidationError into one readable string."""
    return "; ".join(f"{'.'.join(str(p) for p in err['loc'])}: {err['msg']}" for err in e.errors())
