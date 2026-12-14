from concurrent.futures import ThreadPoolExecutor

from app import aws_region_catalog_store as store
from test_cost_pricing_reads_postgres import pricing_postgres  # isolated schema fixture


def test_concurrent_publications_do_not_overwrite_newer_catalog(pricing_postgres):
    engine = pricing_postgres
    with engine.begin() as connection:
        store.install(connection)

    def publish(code):
        with engine.begin() as connection:
            return store.publish(connection, revision=0, regions=[{'code': code, 'name': code}],
                                 source='AWS_PUBLIC_REFERENCE')

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(publish, ['us-east-1', 'sa-east-1']))
    assert sorted(results) == [False, True]
    with engine.connect() as connection:
        current = store.get(connection)
    assert current['revision'] == 1 and len(current['regions']) == 1
