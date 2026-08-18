"""
Pydantic v2 schemas.

These enforce the "shape" level validation rules from the challenge:
  - all fields required
  - datetime must be ISO-8601
  - batch size between 1 and 1000

Referential validation (department_id / job_id must exist) can't be done
here since it needs a DB lookup -> that happens in app/crud.py.
"""
from datetime import datetime as dt
from typing import Any, Dict, List
from pydantic import BaseModel, field_validator, conlist


def _validate_iso8601(value: str) -> str:
    if value is None or not str(value).strip():
        raise ValueError("datetime is required")
    v = str(value).strip()
    try:
        # Accept the canonical 'Z' suffix form from the spec...
        dt.strptime(v, "%Y-%m-%dT%H:%M:%SZ")
        return v
    except ValueError:
        pass
    try:
        # ...and any other valid ISO-8601 offset form.
        dt.fromisoformat(v.replace("Z", "+00:00"))
        return v
    except ValueError:
        raise ValueError(f"datetime '{value}' is not valid ISO-8601 (e.g. 2021-07-27T16:02:08Z)")


def _required_str(value: str, field_name: str) -> str:
    if value is None or not str(value).strip():
        raise ValueError(f"{field_name} is required")
    return str(value).strip()


class DepartmentIn(BaseModel):
    id: int
    department: str

    @field_validator("department")
    @classmethod
    def department_required(cls, v):
        return _required_str(v, "department")


class JobIn(BaseModel):
    id: int
    job: str

    @field_validator("job")
    @classmethod
    def job_required(cls, v):
        return _required_str(v, "job")


class HiredEmployeeIn(BaseModel):
    id: int
    name: str
    datetime: str
    department_id: int
    job_id: int

    @field_validator("name")
    @classmethod
    def name_required(cls, v):
        return _required_str(v, "name")

    @field_validator("datetime")
    @classmethod
    def datetime_iso(cls, v):
        return _validate_iso8601(v)


class RawBatch(BaseModel):
    """
    Generic batch envelope used at the HTTP layer.

    Deliberately loose (Dict[str, Any] items) apart from the 1-1000 size
    constraint from Requirement 2 ("batch ingestion from 1 up to 1000 rows").
    Per-record field validation (required fields, ISO datetime, referential
    integrity) intentionally happens ONE ROW AT A TIME inside app/crud.py
    -> that's what lets a batch partially succeed: valid rows are inserted,
    invalid rows are rejected + logged, instead of one bad row failing the
    entire request with a generic 422.
    """
    records: conlist(Dict[str, Any], min_length=1, max_length=1000)


# Kept as aliases for readability/OpenAPI docs at each endpoint.
BatchDepartments = RawBatch
BatchJobs = RawBatch
BatchHiredEmployees = RawBatch


class BatchResult(BaseModel):
    """Response returned by every batch-ingestion endpoint."""
    table: str
    received: int
    inserted: int
    rejected: int
    errors: List[dict] = []
