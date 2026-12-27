"""Bootstrap the test application before pytest imports any test module."""

import os


# app.main creates its engine and reads its password at import time. Never use
# a developer's application database or secret for test collection. PostgreSQL
# integration fixtures explicitly opt in via RAIJIN_TEST_POSTGRES_URL instead.
os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"
os.environ["POSTGRES_PASSWORD_FILE"] = os.devnull
