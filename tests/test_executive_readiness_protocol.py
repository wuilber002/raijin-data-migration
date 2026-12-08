"""Small protocol checks, independent of domain fixtures/cloud/HTTP."""
import json

import pytest
from sqlalchemy import create_engine, select

from app import console_executive_readiness as ready, console_read_scope as scope
from app import console_inventory_generations as inventory


@pytest.fixture
def checkpoint():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    current = dict(tenant_id='test', generation='a'*32)
    source = dict(id=17, status='DISCOVERED', discovery_generation=1,
        discovery_completed_at='2026-12-08T00:00:00Z', discovery_requested_at=None)
    with engine.begin() as c:
        scope.metadata.create_all(c)
        c.execute(scope.cursors.insert().values(tenant_id='test', entity_type=ready.KIND, owner_id=17,
            cursor_key=json.dumps(dict(generation=current['generation'], token=inventory.completion(source), key='last-key')),
            cursor_id=55, done=False))
    yield engine, current, source
    engine.dispose()


def test_empty_eof_keeps_last_applied_checkpoint(checkpoint):
    engine, current, source = checkpoint
    with engine.begin() as c:
        ready.acknowledge(c, current, dict(source=source, rows=[], eof=True), [('sources', 17)])
        row = c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND)).mappings().one()
        assert row['done'] and row['cursor_id'] == 55
        assert json.loads(row['cursor_key'])['key'] == 'last-key'
        assert ready.covered(c, current, source)


@pytest.mark.parametrize('consumed,identity,key,done', [
    ([], 55, 'last-key', False),
    ([('objects', 60)], 60, 'next-1', False),
    ([('objects', 60), ('objects', 65)], 65, 'next-2', True),
    ([('objects', 65)], 55, 'last-key', False),
])
def test_only_contiguous_applied_prefix_advances(checkpoint, consumed, identity, key, done):
    engine, current, source = checkpoint
    page = dict(source=source, rows=[dict(id=60, object_key='next-1'), dict(id=65, object_key='next-2')], eof=True)
    with engine.begin() as c:
        ready.acknowledge(c, current, page, consumed)
        row = c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND)).mappings().one()
        assert row['cursor_id'] == identity and row['done'] is done
        assert json.loads(row['cursor_key'])['key'] == key


def test_old_discovery_or_root_generation_is_not_coverage(checkpoint):
    engine, current, source = checkpoint
    with engine.begin() as c:
        c.execute(scope.cursors.update().values(done=True))
        assert ready.covered(c, current, source)
        assert not ready.covered(c, dict(current, generation='b'*32), source)
        assert not ready.covered(c, current, dict(source, discovery_generation=2))
        assert not ready.covered(c, current, dict(source, status='DISCOVERING'))
