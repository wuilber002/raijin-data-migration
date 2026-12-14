import json
from pathlib import Path

import pytest


def test_backup_settings_script_parses_and_uses_only_admin_endpoints():
    quickjs = pytest.importorskip('quickjs')
    source = Path('app/static/backup-settings.js').read_text()
    quickjs.Context().eval('new Function(' + json.dumps(source) + ')')
    assert '/api/admin/postgres-backup/configuration' in source
    assert '/api/admin/postgres-backup/test-access' in source
    assert '/api/admin/postgres-backup/run' in source
    assert 'getRandomValues' in source
    assert 'namespace:field' not in source  # namespace cannot be sent by the operator
