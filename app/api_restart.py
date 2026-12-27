"""A completed bootstrap belongs to one managed API container, never a host volume."""
import os
from pathlib import Path

from sqlalchemy import text

from app import production_migrations as migrations
from app.runtime_context import RAIJIN_BUILD_REVISION


def container_receipt(engine):
    if os.getenv("RAIJIN_MANAGED_WEB") == "1" and engine.dialect.name == "postgresql":
        # Podman retains the writable layer on restart and discards it on
        # --replace, including a rollback or reinstall of the very same build.
        return Path("/app/.raijin-api-ready")
    return None


def _stamp(engine):
    with engine.begin() as db:
        db.execute(text("SET TRANSACTION READ ONLY"))
        db.execute(text("SET LOCAL lock_timeout = '2s'"))
        db.execute(text("SET LOCAL statement_timeout = '5s'"))
        row = db.execute(text("""
            SELECT current_database(), current_schema(), 'raijin_schema_revisions'::regclass::oid,
                   version, checksum, applied_at
            FROM raijin_schema_revisions ORDER BY version DESC LIMIT 1
        """)).first()
        if not row or row.version != migrations.PRODUCTION_SCHEMA_VERSION or not row.checksum:
            raise migrations.ProductionMigrationError("Managed API requires the installed schema revision")
        migrations.validate_existing_revision_history(db)
        return repr((RAIJIN_BUILD_REVISION, tuple(row)))


def record(engine, receipt):
    stamp = _stamp(engine)
    temporary = receipt.with_suffix(".pending")
    temporary.write_text(stamp, encoding="utf-8")
    temporary.replace(receipt)


def verify(engine, receipt):
    if _stamp(engine) != receipt.read_text(encoding="utf-8"):
        raise migrations.ProductionMigrationError("Database or build changed; restart via the managed launcher")
