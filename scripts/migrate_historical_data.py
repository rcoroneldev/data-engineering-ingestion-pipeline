"""
Historical Data Migration (Challenge #1, Requirement 1).

Loads departments.csv, jobs.csv and hired_employees.csv from a directory
(default: ./data) into the SQL database, applying the exact same
validation rules as the REST API (via app.crud), so invalid historical
rows are rejected and logged instead of silently corrupting the DB.

Usage:
    python -m scripts.migrate_historical_data
    python -m scripts.migrate_historical_data --data-dir /path/to/csvs
"""
import argparse
import csv
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.database import SessionLocal, init_db
from app import crud


def read_csv(path: str, fieldnames: list[str]) -> list[dict]:
    """
    The source CSVs have NO header row (see the challenge's data model),
    so fieldnames are supplied explicitly. Blank string values are
    normalized to None so pydantic's "required field" validation catches
    them correctly.
    """
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for raw_row in csv.reader(f):
            raw_row = [c.strip() for c in raw_row]
            row = dict(zip(fieldnames, raw_row))
            row = {k: (v if v != "" else None) for k, v in row.items()}
            # Cast numeric-looking fields for the int fields; leave as-is
            # (str) if not castable so pydantic reports a clean type error.
            for int_field in ("id", "department_id", "job_id"):
                if int_field in row and row[int_field] is not None:
                    try:
                        row[int_field] = int(row[int_field])
                    except ValueError:
                        pass  # keep original -> pydantic will reject it
            rows.append(row)
    return rows


def main():
    parser = argparse.ArgumentParser(description="Migrate historical CSV data into the SQL DB")
    parser.add_argument("--data-dir", default="data", help="Directory containing the CSV files")
    args = parser.parse_args()

    init_db()
    db = SessionLocal()

    try:
        dep_rows = read_csv(os.path.join(args.data_dir, "departments.csv"), ["id", "department"])
        dep_result = crud.ingest_departments(db, dep_rows, source="migration_script")
        print(f"[departments] received={dep_result.received} inserted={dep_result.inserted} "
              f"rejected={dep_result.rejected}")

        job_rows = read_csv(os.path.join(args.data_dir, "jobs.csv"), ["id", "job"])
        job_result = crud.ingest_jobs(db, job_rows, source="migration_script")
        print(f"[jobs] received={job_result.received} inserted={job_result.inserted} "
              f"rejected={job_result.rejected}")

        emp_rows = read_csv(
            os.path.join(args.data_dir, "hired_employees.csv"),
            ["id", "name", "datetime", "department_id", "job_id"],
        )
        emp_result = crud.ingest_hired_employees(db, emp_rows, source="migration_script")
        print(f"[hired_employees] received={emp_result.received} inserted={emp_result.inserted} "
              f"rejected={emp_result.rejected}")

        if emp_result.errors:
            print("\nRejected hired_employees rows:")
            for e in emp_result.errors:
                print(f"  - {e['row']} -> {e['error']}")

        print("\nSee logs/invalid_records.log (and the invalid_records DB table) "
              "for the full audit trail of every rejected row.")
    finally:
        db.close()


if __name__ == "__main__":
    main()
