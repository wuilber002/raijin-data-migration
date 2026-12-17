"""Local planning evidence for bounded flight-board idle-gap probes."""
from sqlalchemy import text

from test_cost_pricing_reads_postgres import pricing_postgres


def test_idle_gap_existence_matches_count_on_sparse_and_dense_data(pricing_postgres, record_property):
    with pricing_postgres.begin() as connection:
        connection.execute(text('''CREATE TEMP TABLE idle_probe_items (
            id bigint PRIMARY KEY, source_id bigint NOT NULL, available_at timestamptz NOT NULL
        ) ON COMMIT DROP'''))
        connection.execute(text('''CREATE TEMP TABLE idle_probe_segments (
            queue_item_id bigint NOT NULL, started_at timestamptz NOT NULL
        ) ON COMMIT DROP'''))
        connection.execute(text('''INSERT INTO idle_probe_items
            SELECT id, 1, '2026-01-01'::timestamptz FROM generate_series(1,50000) AS id'''))
        connection.execute(text('''INSERT INTO idle_probe_segments
            SELECT id, '2026-01-02'::timestamptz FROM generate_series(1,50000) AS id'''))
        connection.execute(text('CREATE INDEX ON idle_probe_items (source_id, available_at)'))
        connection.execute(text('CREATE INDEX ON idle_probe_segments (started_at)'))
        connection.execute(text('CREATE INDEX ON idle_probe_segments (queue_item_id)'))
        connection.execute(text('ANALYZE idle_probe_items'))
        connection.execute(text('ANALYZE idle_probe_segments'))
        predicate = '''FROM idle_probe_items q JOIN idle_probe_segments s ON s.queue_item_id=q.id
            WHERE q.source_id=1 AND q.available_at <= '2026-01-01'::timestamptz
            AND s.started_at >= :after'''
        evidence = {}
        for label, after, expected in [('dense', '2026-01-02', True), ('empty', '2026-01-03', False)]:
            params = {'after': after}
            count = connection.scalar(text('SELECT count(q.id) ' + predicate), params)
            present = connection.scalar(text('SELECT q.id ' + predicate + ' LIMIT 1'), params)
            assert (count > 0) == (present is not None) == expected
            plan = connection.execute(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) SELECT q.id '
                + predicate + ' LIMIT 1'), params).scalars().all()
            evidence[label] = '\n'.join(plan)
        record_property('synthetic_postgres_existence_plans', str(evidence))
        for label, plan in evidence.items():
            print(f'Local idle-gap {label} plan:\n{plan}')
