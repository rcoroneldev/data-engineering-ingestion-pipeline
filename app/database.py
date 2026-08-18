"""
Database configuration.

Uses SQLAlchemy so the underlying SQL engine is swappable via the
DATABASE_URL environment variable:

  - SQLite (default, zero-setup):    sqlite:///./globant.db
  - PostgreSQL (docker-compose):     postgresql://user:pass@host:5432/dbname
  - Azure SQL Database (production): mssql+pyodbc://user:pass@server.database.windows.net:1433/dbname?driver=ODBC+Driver+18+for+SQL+Server

Any SQL database supported by SQLAlchemy will work without code changes.

Azure SQL notes:
  - Requires `pip install pyodbc` and the "ODBC Driver 18 for SQL Server"
    installed at the OS level (see Dockerfile.azure). The base python:slim
    image doesn't ship it, hence the separate Dockerfile for Azure builds.
  - Prefer Azure AD / managed identity over SQL auth in production. With
    managed identity, DATABASE_URL omits user/pass and pyodbc negotiates
    the token via the "Authentication=ActiveDirectoryMsi" connection
    attribute instead - see infra/azure-deploy.sh for the exact string
    used when wiring the Container App's identity to Azure SQL.
"""
import os
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker, declarative_base

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./globant.db")

# check_same_thread only needed for sqlite
connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}

engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_db():
    """FastAPI dependency that yields a DB session and always closes it."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    """Create all tables. Called on app startup and in the migration script."""
    from app import models  # noqa: F401  (ensures models are registered)
    Base.metadata.create_all(bind=engine)
