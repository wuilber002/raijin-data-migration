import importlib.util
import os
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
    assert "não comprova restaurabilidade" in page
