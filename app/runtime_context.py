"""Immutable execution context for the Raijin production runtime."""

from __future__ import annotations

from dataclasses import dataclass
import os
from uuid import UUID


RAIJIN_SERVICE_VERSION = os.environ.get("RAIJIN_SERVICE_VERSION", "0.8.11").strip() or "0.8.11"
RAIJIN_BUILD_REVISION = os.environ.get("RAIJIN_BUILD_REVISION", "development").strip() or "development"


def boot_identity() -> str | None:
    """Read the current Linux boot identifier; no cloud or database access."""
    try:
        with open('/proc/sys/kernel/random/boot_id', encoding='ascii') as handle:
            return str(UUID(handle.read(64).strip()))
    except (OSError, ValueError):
        return None


@dataclass(frozen=True)
class RuntimeContext:
    database_url: str

    @classmethod
    def from_environ(cls, environ: dict[str, str] | None = None) -> "RuntimeContext":
        values = os.environ if environ is None else environ
        database_url = values.get("DATABASE_URL", "")
        if not database_url:
            raise RuntimeError("DATABASE_URL is required")
        return cls(database_url=database_url)

def load_runtime_context(environ: dict[str, str] | None = None) -> RuntimeContext:
    return RuntimeContext.from_environ(environ)
