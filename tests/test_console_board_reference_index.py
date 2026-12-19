"""Optional indexed reference path; never creates production indexes."""
from sqlalchemy import text

from app import console_flight_board_reference as reference, main
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def test_optional_full_index_preserves_reference_and_falls_back(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    with factory.begin() as session:
        other = main.Wave(source_id=source, name='other', max_bytes=1, restore_days=1, restore_tier='BULK')
        session.add(other); session.flush()
        session.add_all([main.ObjectRecord(source_id=source, wave_id=other.id, object_key=f'other-{i}',
            size_bytes=1, state='DISCOVERED') for i in range(300)])
    waves, objects, _at = seed(factory, source)
    with factory.begin() as session:
        foreign = main.Source(name='foreign', s3_bucket='foreign', aws_region='us-east-1', destination_bucket='target')
        session.add(foreign);session.flush()
        row = main.ObjectRecord(source_id=foreign.id, wave_id=waves[0], object_key='foreign-wave-member',
                                size_bytes=7, state='DISCOVERED')
        session.add(row);session.flush();ceiling=row.id
    with engine.begin() as connection:
        assert not reference.wave_ordered_index_available(connection)
        connection.execute(text('CREATE INDEX lab_partial ON objects (wave_id,id) WHERE is_current_revision'))
        connection.execute(text('CREATE INDEX lab_wrong_order ON objects (id,wave_id)'))
        connection.execute(text('CREATE INDEX lab_reverse ON objects (wave_id,id DESC)'))
        assert not reference.wave_ordered_index_available(connection)
        global_page = reference.admitted_page(connection, source, waves[0], 0, ceiling=ceiling, limit=4,
                                               prefer_wave_index=True)
        assert all(row['wave_id'] != waves[0] for row in global_page)
        connection.execute(text('CREATE INDEX lab_wave_id ON objects (wave_id,id)'))
        assert reference.wave_ordered_index_available(connection)
        indexed_page = reference.admitted_page(connection, source, waves[0], 0, ceiling=ceiling, limit=4,
                                                prefer_wave_index=True)
        assert [row['id'] for row in indexed_page] == objects
        # EXPLAIN proves a local index path exists, not which plan production uses.
        connection.execute(text('SET LOCAL enable_seqscan=off'))
        plan = connection.execute(text('EXPLAIN (FORMAT JSON) SELECT id FROM objects WHERE wave_id=:wave '
                                       'AND id > 0 AND id <= :ceiling ORDER BY id LIMIT 4'),
                                  {'wave': waves[0], 'ceiling': ceiling}).scalar_one()
        assert 'lab_wave_id' in str(plan)
    def fold(prefer):
        state = reference.initial(waves[0], ceiling)
        with engine.begin() as connection:
            while not state['done']:
                rows = reference.admitted_page(connection, source, waves[0], state['cursor'], ceiling=ceiling,
                                               limit=4, prefer_wave_index=prefer)
                state = reference.advance(state, rows, 4)
        return reference.result(state)
    global_result = fold(False)
    assert global_result['total_objects'] == 5 and global_result['total_bytes'] == 107
    assert fold(True) == global_result
    # A later transaction may lose the index: the same cursor remains usable.
    with engine.begin() as connection:
        state = reference.advance(reference.initial(waves[0], ceiling),
            reference.admitted_page(connection, source, waves[0], 0, ceiling=ceiling, limit=4, prefer_wave_index=True), 4)
        connection.execute(text('DROP INDEX lab_wave_id'))
        assert not reference.wave_ordered_index_available(connection)
        while not state['done']:
            state = reference.advance(state, reference.admitted_page(connection, source, waves[0], state['cursor'],
                ceiling=ceiling, limit=4, prefer_wave_index=True), 4)
    assert reference.result(state) == global_result
