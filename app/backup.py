"""
Backup (export to AVRO) and Restore (load from AVRO) for each table.
Requirements 4 & 5 of the challenge.

Reads/writes go through app.storage_backend, so the same code works
whether backups land on local disk (default) or in Azure Blob Storage
(STORAGE_BACKEND=azure) - see app/storage_backend.py.
"""
from io import BytesIO

from fastavro import writer, reader, parse_schema
from sqlalchemy.orm import Session

from app import models
from app.storage_backend import get_storage_backend

_SCHEMAS = {
    "departments": {
        "type": "record", "name": "Department", "fields": [
            {"name": "id", "type": "int"},
            {"name": "department", "type": "string"},
        ],
    },
    "jobs": {
        "type": "record", "name": "Job", "fields": [
            {"name": "id", "type": "int"},
            {"name": "job", "type": "string"},
        ],
    },
    "hired_employees": {
        "type": "record", "name": "HiredEmployee", "fields": [
            {"name": "id", "type": "int"},
            {"name": "name", "type": "string"},
            {"name": "datetime", "type": "string"},
            {"name": "department_id", "type": "int"},
            {"name": "job_id", "type": "int"},
        ],
    },
}

_MODELS = {
    "departments": models.Department,
    "jobs": models.Job,
    "hired_employees": models.HiredEmployee,
}


def _table_to_dicts(db: Session, table: str) -> list[dict]:
    model = _MODELS[table]
    cols = [c.name for c in model.__table__.columns]
    return [{c: getattr(row, c) for c in cols} for row in db.query(model).all()]


def backup_table(db: Session, table: str) -> str:
    if table not in _SCHEMAS:
        raise ValueError(f"Unknown table '{table}'")
    records = _table_to_dicts(db, table)
    schema = parse_schema(_SCHEMAS[table])

    buf = BytesIO()
    writer(buf, schema, records)

    backend = get_storage_backend()
    return backend.write(f"{table}.avro", buf.getvalue())


def backup_all_tables(db: Session) -> dict:
    return {t: backup_table(db, t) for t in _SCHEMAS}


def restore_table(db: Session, table: str, mode: str = "replace") -> int:
    """
    Restore a table from its AVRO backup.
    mode="replace" -> wipes the table first (default, avoids duplicate-PK errors)
    mode="append"  -> inserts on top of existing rows (skips rows whose id exists)
    """
    if table not in _SCHEMAS:
        raise ValueError(f"Unknown table '{table}'")
    model = _MODELS[table]

    backend = get_storage_backend()
    data = backend.read(f"{table}.avro")  # raises FileNotFoundError if absent
    records = list(reader(BytesIO(data)))

    if mode == "replace":
        db.query(model).delete()
        db.commit()

    restored = 0
    for rec in records:
        if mode == "append" and db.get(model, rec["id"]) is not None:
            continue
        db.add(model(**rec))
        restored += 1
    db.commit()
    return restored
