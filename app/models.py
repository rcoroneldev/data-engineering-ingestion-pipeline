from sqlalchemy import Column, Integer, String, ForeignKey, DateTime, Text, func
from app.database import Base


class Department(Base):
    __tablename__ = "departments"

    id = Column(Integer, primary_key=True, index=True, autoincrement=False)
    department = Column(String, nullable=False)


class Job(Base):
    __tablename__ = "jobs"

    id = Column(Integer, primary_key=True, index=True, autoincrement=False)
    job = Column(String, nullable=False)


class HiredEmployee(Base):
    __tablename__ = "hired_employees"

    id = Column(Integer, primary_key=True, index=True, autoincrement=False)
    name = Column(String, nullable=False)
    # Stored as the original ISO-8601 string (validated at the API layer).
    datetime = Column(String, nullable=False)
    department_id = Column(Integer, ForeignKey("departments.id"), nullable=False)
    job_id = Column(Integer, ForeignKey("jobs.id"), nullable=False)


class InvalidRecord(Base):
    """
    Audit trail for every record rejected by validation (Requirement 3:
    'MUST be logged'). Rejected records are also written to a rotating
    file log (see app/logging_config.py) so both a queryable DB trail
    and a plain-text log exist.
    """
    __tablename__ = "invalid_records"

    id = Column(Integer, primary_key=True, autoincrement=True)
    table_name = Column(String, nullable=False)
    raw_data = Column(Text, nullable=False)   # JSON-serialized original row
    error = Column(Text, nullable=False)
    source = Column(String, nullable=False)   # "api" or "migration_script"
    created_at = Column(DateTime, server_default=func.now())
