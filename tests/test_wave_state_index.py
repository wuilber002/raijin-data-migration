import os
import re
import subprocess
from pathlib import Path

import pytest
from sqlalchemy import text

from app.main import ObjectRecord
from test_cost_pricing_reads_postgres import pricing_postgres


def test_new_schema_declares_wave_state_index():
    index = next(i for i in ObjectRecord.__table__.indexes if i.name == 'ix_objects_wave_state')
    assert [c.name for c in index.columns] == ['wave_id', 'state']


@pytest.mark.parametrize('initial,final,expected,creates', [
    ('READY', 'READY', 0, False), ('INCOMPATIBLE', 'READY', 1, False),
    ('MISSING', 'READY', 0, True), ('MISSING', 'INCOMPATIBLE', 1, True),
])
def test_online_script_checks_before_and_after_creation(tmp_path, initial, final, expected, creates):
    podman = tmp_path / 'podman'
    podman.write_text('''#!/bin/sh
if [ "$1" = container ]; then exit 0; fi
case "$*" in
  *CREATE\\ INDEX\\ CONCURRENTLY*) printf 'created' > "$MARKER" ;;
  *) if [ -f "$MARKER" ]; then printf '%s\\n' "$FINAL"; else printf '%s\\n' "$INITIAL"; fi ;;
esac
''')
    podman.chmod(0o755)
    marker = tmp_path / 'created'
    env = dict(os.environ, PATH=str(tmp_path) + os.pathsep + os.environ['PATH'],
               MARKER=str(marker), INITIAL=initial, FINAL=final)
    result = subprocess.run(['bash', 'scripts/create-wave-state-index.sh'], env=env, capture_output=True, text=True)
    assert result.returncode == expected, result.stderr
    assert marker.exists() == creates


def test_postgres_planner_can_find_empty_wave_state_using_composite_index(pricing_postgres):
    engine = pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE objects (id bigint PRIMARY KEY, wave_id bigint, state varchar(40))'))
        connection.execute(text("INSERT INTO objects SELECT i, 118, 'TRANSFERRED' FROM generate_series(1, 20000) i"))
        schema = connection.scalar(text('SELECT current_schema()'))
        script = Path('scripts/create-wave-state-index.sh').read_text()
        status = re.search(r'-Atq -c "(.*?)"\n}', script, re.DOTALL).group(1).replace('public.', schema + '.')
        assert connection.scalar(text(status)) == 'MISSING'
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as connection:
        connection.execute(text('CREATE INDEX CONCURRENTLY ix_objects_wave_state ON objects (wave_id, state)'))
    with engine.begin() as connection:
        assert connection.scalar(text(status)) == 'READY'
        connection.execute(text('ANALYZE objects'))
        plan = '\n'.join(connection.execute(text("EXPLAIN SELECT id FROM objects WHERE wave_id=118 AND state IN "
            "('RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING') LIMIT 1")).scalars())
        assert 'ix_objects_wave_state' in plan
