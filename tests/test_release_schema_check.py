"""The pre-push check must validate the outgoing commit, not local edits."""

import json
from pathlib import Path
import subprocess
import sys


def test_check_uses_both_schema_fields_at_the_pushed_revision(tmp_path):
    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "user.name=Test", "-c", "user.email=test@example.org",
             "-c", "commit.gpgsign=false", *args], cwd=tmp_path, text=True
        ).strip()

    git("init", "-q")
    (tmp_path / "app").mkdir()
    (tmp_path / "app/production_migrations.py").write_text(
        "raise RuntimeError('Do not execute the application')\nPRODUCTION_SCHEMA_VERSION = 172\n"
    )
    path = tmp_path / "release-manifest.json"
    script = Path("scripts/check_release_schema.py").resolve()
    for contract, required, mode in [
        (171, 172, "EXPAND_ONLY"), (172, 171, "EXPAND_ONLY"),
        (172, 172, "OTHER"), (172, 172, "EXPAND_ONLY"),
    ]:
        path.write_text(json.dumps({
            "contracts": {"database_schema": contract},
            "database_migration": {"required_revision": required, "mode": mode},
        }))
        git("add", "app", path.name)
        git("commit", "-m", "Test revision")
        tip = git("rev-parse", "HEAD")
        path.write_text("{}")
        result = subprocess.run([sys.executable, script, tip], cwd=tmp_path, capture_output=True, text=True)
        if (contract, required, mode) == (172, 172, "EXPAND_ONLY"):
            assert result.returncode == 0, result.stderr
        else:
            assert result.returncode != 0 and "expected" in result.stderr
