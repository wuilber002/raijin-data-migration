"""Legacy operations keeps exact scope while avoiding a second full pass."""
from datetime import timedelta

import pytest
from sqlalchemy import event

from app import main
from test_restored_transfer_priority import session


@pytest.mark.parametrize('scoped', [False, True])
def test_inventory_and_restore_totals_share_one_read_only_aggregate(session, scoped):
    at = main.utcnow()
    projects = [main.MigrationProject(name=name) for name in ('one', 'other')]
    session.add_all(projects)
    session.flush()
    sources = [main.Source(name=p.name, migration_project_id=p.id, s3_bucket=p.name,
                          destination_bucket='dummy', aws_region='us-east-1') for p in projects]
    session.add_all(sources)
    session.flush()
    # Historical revisions and restored-without-request retain their original
    # semantics; no implicit current-revision/archive filter is introduced.
    for index, source in enumerate(sources):
        for n in range(4):
            session.add(main.ObjectRecord(source_id=source.id, object_key=str(n), size_bytes=2**44+n,
                is_current_revision=n != 3, state='DISCOVERED',
                restore_requested_at=at-timedelta(days=2) if n in (0, 1) else None,
                restored_at=at-timedelta(days=1) if n in (1, 2) else None))
    session.add(main.RuntimeSettings(id=1))
    session.commit()
    queries = []
    def observe(_c, _cur, sql, *_a):
        queries.append(' '.join(sql.lower().split()))
    event.listen(session.bind, 'before_cursor_execute', observe)
    try:
        result = main.operations_overview(session=session, project_id=projects[0].id if scoped else None)
    finally:
        event.remove(session.bind, 'before_cursor_execute', observe)
    factor = 1 if scoped else 2
    assert result['objects'] == 4 * factor
    assert result['bytes'] == (4 * 2**44 + 6) * factor
    assert result['activity']['restore_requested_total'] == 2 * factor
    assert result['activity']['restore_available_total'] == factor
    shared = [q for q in queries if 'from objects' in q and 'filter (where objects.restore_requested_at' in q]
    assert len(shared) == 1
    assert 'sum(objects.size_bytes)' in shared[0]
    assert ('from sources' in shared[0]) == scoped
    assert not any(q.startswith(('insert', 'update', 'delete')) for q in queries)
