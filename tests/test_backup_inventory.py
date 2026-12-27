import importlib.util
import json
import os
import subprocess
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "backup-inventory.py"
spec = importlib.util.spec_from_file_location("raijin_backup_inventory", SCRIPT)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_backup_inventory_counts_dumps_and_only_checks_format_header(tmp_path):
    daily = tmp_path / "migration-daily-20261129T000000Z.dump"
    update = tmp_path / "migration-update-20261130T000000Z.dump"
    malformed = tmp_path / "migration-update-20261128T000000Z.dump"
    daily.write_bytes(b"PGDMPdaily")
    update.write_bytes(b"PGDMPupdate")
    malformed.write_bytes(b"not a PostgreSQL dump")
    os.utime(daily, (100, 100))
    os.utime(update, (300, 300))
    os.utime(malformed, (200, 200))
    (tmp_path / "migration-update-symlink.dump").symlink_to(update)

    result = module.collect_backup_inventory(tmp_path)

    assert result["count"] == 3
    assert result["update_count"] == 2
    assert result["daily_count"] == 1
    assert result["update_retention_limit"] == 7
    assert result["total_bytes"] == sum(path.stat().st_size for path in (daily, update, malformed))
    assert [item["name"] for item in result["items"]] == [update.name, malformed.name, daily.name]
    assert [item["format_ok"] for item in result["items"]] == [True, False, True]
    assert result["filesystem_free_bytes"] is not None


def test_host_status_exposes_backup_inventory_without_claiming_restore_proof():
    host = (SCRIPT.parent / "write-platform-status.sh").read_text(encoding="utf-8")
    page = (SCRIPT.parents[1] / "app/static/index.html").read_text(encoding="utf-8")
    assert '"postgres_backup_inventory":%s' in host
    assert "backup-inventory.py" in host
    assert "postgresBackupInventoryMarkup" in page
    assert "label('free'," in page
    for locale, warning in [('pt-BR', 'não comprova restaurabilidade'), ('en-US', 'does not prove recoverability')]:
        catalog = SCRIPT.parents[1] / "app/static/locales" / (locale + ".json")
        assert warning in json.loads(catalog.read_text(encoding="utf-8"))["backupInventory.free"]


def test_backup_headroom_matches_precheck_and_warns_before_failure():
    gib = 1024**3
    policy = {"database_bytes": 20 * gib, "minimum_free_bytes": 10 * gib,
              "size_multiplier_percent": 120}
    assert module.backup_headroom(33 * gib, **policy)["state"] == "BLOCKED"
    warning = module.backup_headroom(36 * gib, **policy)
    assert warning["state"] == "WARNING"
    assert warning["required_free_bytes"] == 34 * gib
    assert warning["warning_free_bytes"] == 39 * gib
    assert warning["headroom_bytes"] == 2 * gib
    assert module.backup_headroom(40 * gib, **policy)["state"] == "READY"
    assert module.backup_headroom(40 * gib, database_bytes=None,
                                  minimum_free_bytes=10 * gib,
                                  size_multiplier_percent=120)["state"] == "UNKNOWN"


def test_host_collects_current_database_size_without_blocking_status_on_failure():
    host = (SCRIPT.parent / "write-platform-status.sh").read_text(encoding="utf-8")
    backup = (SCRIPT.parent / "backup-postgres.sh").read_text(encoding="utf-8")
    page = (SCRIPT.parents[1] / "app/static/index.html").read_text(encoding="utf-8")
    assert "SELECT pg_database_size(current_database())" in host
    assert "|| true" in host
    assert '"$backup_root" "$database_bytes"' in host
    assert "size_multiplier_percent / 100 + minimum_free_bytes" in backup
    assert "backupHeadroomAlert(platform)" in page
    assert "ticker.backupWarning" in page
    assert "Margem baixa para o próximo backup PostgreSQL" in (SCRIPT.parents[1] / "app/static/locales/pt-BR.json").read_text()


def test_isolated_restore_verifier_never_targets_the_production_database():
    script = SCRIPT.parent / "verify-postgres-backup.sh"
    source = script.read_text(encoding="utf-8")
    recovery = (SCRIPT.parent / "restore-postgres.sh").read_text(encoding="utf-8")
    bootstrap = (SCRIPT.parent / "bootstrap.sh").read_text(encoding="utf-8")
    subprocess.run(["bash", "-n", str(script)], check=True)
    assert 'scratch_db="raijin_verify_' in source
    assert 'createdb -U migration -O migration "$scratch_db"' in source
    assert 'pg_restore -U migration -d "$scratch_db"' in source
    assert 'dropdb -U migration --force "$scratch_db"' in source
    assert 'pg_restore -U migration -d migration' not in source
    assert 'dropdb -U migration --force migration' not in source
    assert 'trap cleanup EXIT' in source
    assert 'available_bytes < required_bytes' in source
    assert '/run/lock/raijin-postgres-restore.lock' in source
    assert '/run/lock/raijin-postgres-restore.lock' in recovery
    assert 'raijin-verify-postgres-backup' in bootstrap
