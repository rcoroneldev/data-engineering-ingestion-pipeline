"""
Logging mechanism for rejected records (Requirement 3: 'MUST be logged').

Two channels are used, on purpose:
  1. A plain-text rotating file log (logs/invalid_records.log) -> good for
     ops/tailing and for the "not mandatory but evaluated" observability point.
  2. The invalid_records DB table (see app/models.py) -> good for querying,
     e.g. "show me all rejected hired_employees rows from today".
"""
import json
import logging
import os
from logging.handlers import RotatingFileHandler

LOG_DIR = os.getenv("LOG_DIR", "logs")
os.makedirs(LOG_DIR, exist_ok=True)

_logger = logging.getLogger("invalid_records")
_logger.setLevel(logging.INFO)

if not _logger.handlers:
    handler = RotatingFileHandler(
        os.path.join(LOG_DIR, "invalid_records.log"),
        maxBytes=5 * 1024 * 1024,
        backupCount=3,
    )
    formatter = logging.Formatter("%(asctime)s | %(message)s")
    handler.setFormatter(formatter)
    _logger.addHandler(handler)
    _logger.propagate = False  # keep it out of the uvicorn access log


def log_invalid_record(table_name: str, raw_data: dict, error: str, source: str = "api"):
    payload = {
        "table": table_name,
        "source": source,
        "error": error,
        "data": raw_data,
    }
    _logger.info(json.dumps(payload, default=str))
