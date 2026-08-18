import os
import tempfile

import pytest

# Point at an isolated temp SQLite file BEFORE any app module is imported,
# so tests never touch the developer's real globant.db.
_tmp_dir = tempfile.mkdtemp()
os.environ["DATABASE_URL"] = f"sqlite:///{_tmp_dir}/test.db"
os.environ["BACKUP_DIR"] = os.path.join(_tmp_dir, "backups")
os.environ["LOG_DIR"] = os.path.join(_tmp_dir, "logs")

from fastapi.testclient import TestClient  # noqa: E402
from app.main import app  # noqa: E402
from app.database import init_db  # noqa: E402


@pytest.fixture(scope="session", autouse=True)
def _setup_db():
    init_db()
    yield


@pytest.fixture()
def client():
    return TestClient(app)
