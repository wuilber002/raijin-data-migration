"""Archive parser over naturally bounded UTF-8 fragment PKs, not a giant Text.

This proves the source/storage primitive only. It is NOT the Root archive job,
an implicit rollout, a legacy conversion, or a public reader promotion.
"""

import json

from sqlalchemy import text

from app import console_archive_json as parser
from test_cost_pricing_reads_postgres import pricing_postgres


def test_fragment_pk_source_stays_bounded_and_unicode_exact_with_large_surrounding_storage(pricing_postgres):
    document = json.dumps(dict(objects=[dict(id=i, key='a/😀/é-'+str(i), size_bytes=2**56+i)
        for i in range(35)], diagnostic='á😀\\"\n'*7000), ensure_ascii=False)
    chunks = [document[index:index+parser.MAX_CHUNK] for index in range(0, len(document), parser.MAX_CHUNK)]
    with pricing_postgres.connect() as connection:
        with connection.begin():
            connection.execute(text('CREATE TEMP TABLE archive_json_fragments '
                '(document_id bigint NOT NULL,part_id bigint NOT NULL,payload text NOT NULL,PRIMARY KEY(document_id,part_id))'))
            connection.execute(text("INSERT INTO archive_json_fragments SELECT 99,id,repeat('x',8192) "
                'FROM generate_series(1,20000) id'))
            connection.execute(text('INSERT INTO archive_json_fragments VALUES(1,:part,:payload)'),
                [dict(part=index, payload=value) for index, value in enumerate(chunks)])
            connection.execute(text('ANALYZE archive_json_fragments'))
        with connection.begin():
            connection.execute(text('SET TRANSACTION READ ONLY'))
            query = text('SELECT substr(payload,1,8193) FROM archive_json_fragments WHERE document_id=:document AND part_id=:part')
            state, nodes, complete, reads = parser.initial(), [], False, 0
            while not complete:
                part = state['offset']//parser.MAX_CHUNK
                fragment = connection.scalar(query, dict(document=1, part=part))
                assert fragment is not None and len(fragment) <= parser.MAX_CHUNK
                local = state['offset'] % parser.MAX_CHUNK
                step = parser.advance(state, fragment[local:], max_chars=2048, max_nodes=12,
                    eof=part*parser.MAX_CHUNK+len(fragment) == len(document))
                assert len(step['nodes']) <= 12
                nodes.extend(step['nodes'])
                state = parser.restore(parser.checkpoint(step['state']))
                complete = step['complete']
                reads += 1
                assert reads < 200
            assert state['offset'] == len(document)
            assert next(node for node in nodes if node['key'] == 'diagnostic')['chars'] == len(json.loads(document)['diagnostic'])
            for node in nodes:
                raw = document[node['start']:node['end']]
                value = json.loads(raw)
                if node['kind'] == 'string': assert len(value) == node['chars']
            for identity, part in ((1,0), (1,len(chunks)-1), (99,20000)):
                plan = connection.execute(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+query.text),
                    dict(document=identity, part=part)).scalar()[0]['Plan']
                assert plan['Node Type'] == 'Index Scan' and plan['Actual Rows'] == 1
                assert plan.get('Rows Removed by Filter', 0) == 0
                assert sum(plan.get(kind+' '+action+' Blocks', 0) for kind in ('Shared','Local')
                    for action in ('Hit','Read')) < 20
