"""Bootstrap the test application before pytest imports any test module."""

import os
from pathlib import Path


# app.main creates its engine and reads its password at import time. Never use
# a developer's application database or secret for test collection. PostgreSQL
# integration fixtures explicitly opt in via RAIJIN_TEST_POSTGRES_URL instead.
os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"
os.environ["POSTGRES_PASSWORD_FILE"] = os.devnull
# Keep OCI tests independent of collection order and host configuration.
os.environ["OCI_RUNTIME_CONFIG_FILE"] = str(Path(__file__).with_name("oci-runtime-test.json"))
