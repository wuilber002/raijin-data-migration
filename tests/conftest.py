"""Bootstrap the test application before pytest imports any test module."""

import os
import shutil
import tempfile
from pathlib import Path

import pytest


# app.main creates its engine and reads its password at import time. Never use
# a developer's application database or secret for test collection. PostgreSQL
# integration fixtures explicitly opt in via RAIJIN_TEST_POSTGRES_URL instead.
os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"
os.environ["POSTGRES_PASSWORD_FILE"] = os.devnull
# Keep OCI tests independent of collection order and host configuration.
os.environ["OCI_RUNTIME_CONFIG_FILE"] = str(Path(__file__).with_name("oci-runtime-test.json"))


@pytest.fixture
def runtime_database(tmp_path):
    # Keep SQLite file locking and independent connections; only the test DB
    # moves to tmpfs. Host scripts and request files stay on the normal mount.
    try:
        if shutil.disk_usage("/dev/shm").free >= 256 * 1024**2:
            directory = tempfile.TemporaryDirectory(dir="/dev/shm", prefix="raijin-test-")
        else:
            directory = None
    except OSError:
        directory = None
    if directory is None:
        yield tmp_path / "runtime.db"
    else:
        with directory as root:
            yield Path(root) / "runtime.db"
