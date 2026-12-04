"""Bounded, restartable span extraction preserves immutable archive evidence."""

import copy
import json
import random
import time
import tracemalloc

import pytest

from app import console_archive_json as parser


def spans(document, *, chunk_size=13, max_nodes=3, max_chars=None):
    state, found, complete = parser.initial(), [], False
    for _ in range(len(document)*3+10):
        chunk = document[state['offset']:state['offset']+chunk_size]
        step = parser.advance(state, chunk, max_chars=max_chars or chunk_size,
            max_nodes=max_nodes, eof=state['offset']+len(chunk) == len(document))
        assert len(step['nodes']) <= max_nodes
        assert step['consumed'] <= (max_chars or chunk_size)
        assert step['state']['offset'] == state['offset']+step['consumed']
        if not step['complete']:
            assert step['consumed'] or step['nodes']
        found.extend(step['nodes'])
        state = parser.restore(parser.checkpoint(step['state']))  # A new process each unit.
        complete = step['complete']
        if complete:
            break
    assert complete and state['offset'] == len(document)
    return sorted(found, key=lambda item: item['id'])


def reconstruct(document, nodes):
    by_parent = {}
    for node in nodes:
        by_parent.setdefault(node['parent'], []).append(node)
    def decode(node):
        raw = document[node['start']:node['end']]
        expected = json.loads(raw)
        if node['kind'] == 'object':
            children = by_parent.get(node['id'], [])
            assert all(item['key'] is not None and item['index'] is None for item in children)
            assert len({item['key'] for item in children}) == len(children) == node['items']
            value = {item['key']: decode(item) for item in children}
        elif node['kind'] == 'array':
            children = by_parent.get(node['id'], [])
            assert [item['index'] for item in children] == list(range(node['items']))
            value = [decode(item) for item in children]
        else:
            assert node['items'] is None and node['id'] not in by_parent
            value = expected
        assert node['chars'] == (len(expected) if node['kind'] == 'string' else None)
        assert value == expected
        return value
    assert len(by_parent[None]) == 1 and by_parent[None][0]['id'] == 1
    return decode(by_parent[None][0])


VALUES = [None, True, False, 0, -7, 2**63-1, -1.25e-8, '', 'a\\b\n"😀', [], {},
    {'objects': 2402, 'bytes': 5000000000000, 'summary': {'transferred_files': 1512, 'transferred_bytes': 1422499563165},
     'restore_attempts': [{'id': 15, 'diagnosis': {'reasons': [{'code': 'Denied', 'message': 'á 😀 \\ "', 'sample_keys': ['s3/key']}]}},
         {'id': 14, 'diagnosis': None}], 'object_states': {'TRANSFERRED': 1512, 'RESTORED': 890}},
    {'': {'😀'*8: [True, False, None, -0.0, 1.2e30]}}, {'\x00': '\x00\x1f'}]


@pytest.mark.parametrize('value', VALUES)
@pytest.mark.parametrize('ascii_only', [True, False])
@pytest.mark.parametrize('chunk_size,max_nodes', [(1, 1), (7, 3), (97, 2)])
def test_every_chunk_can_resume_in_another_process_with_identical_nodes_and_values(value, ascii_only, chunk_size, max_nodes):
    document = ' \n'+json.dumps(value, ensure_ascii=ascii_only)+'\t '
    result = spans(document, chunk_size=chunk_size, max_nodes=max_nodes)
    assert reconstruct(document, result) == value
    assert result == spans(document, chunk_size=61, max_nodes=parser.MAX_NODES)


@pytest.mark.parametrize('document', ['0', '-0', '1e0', '1E+09', '-1.2E-30', '1.00', '123456789012345678901234567890'])
def test_number_grammar_can_finish_only_at_eof_without_buffering_digits(document):
    result = spans(document, chunk_size=1, max_nodes=1)
    assert len(result) == 1 and result[0]['kind'] == 'number'
    assert document[result[0]['start']:result[0]['end']] == document


@pytest.mark.parametrize('document', ['', ' ', '{', '[', '"', '{"x"', '{"x":', '[1,', '[-', '[1e', '[1.',
    'tru', 'fals', 'nul', '"\\', '"\\u0', '"\\u000g"', '"\\x"', '"unescaped\tcontrol"',
    '{1:2}', '{"a" 2}', '{"a":2,}', '[1,]', '[,1]', '[1 2]', '[{}{}]', '{"a"::1}',
    '{"a":}', '{"a":true false}', '01', '-01', '+1', '.1', '1.', '1e', '1e+', '1e-]',
    'NaN', 'Infinity', 'truex', 'false false', 'null0', '{}[]', '[]}', '\ufeff{}', '\u00a0null'])
def test_invalid_or_truncated_evidence_is_never_certified_as_complete(document):
    with pytest.raises(parser.InvalidArchiveJSON):
        spans(document, chunk_size=1, max_nodes=1)


def test_root_closure_is_not_physical_eof_and_trailing_data_still_gets_checked():
    first = parser.advance(parser.initial(), '{}', eof=False)
    assert first['state']['root_done'] and not first['complete']
    with pytest.raises(parser.InvalidArchiveJSON): parser.advance(first['state'], 'x', eof=True)
    last = parser.advance(first['state'], '  \n', eof=True)
    assert last['complete'] and not last['nodes']


def test_finishing_a_number_can_emit_a_charged_node_without_consuming_the_delimiter():
    first = parser.advance(parser.initial(), '[1', eof=False)
    before = copy.deepcopy(first['state'])
    number = parser.advance(before, ']', max_nodes=1, eof=True)
    assert number['consumed'] == 0 and len(number['nodes']) == 1 and not number['complete']
    assert before == first['state']  # A caller can roll back without a mutated checkpoint.
    closing = parser.advance(number['state'], ']', max_nodes=1, eof=True)
    assert closing['consumed'] == 1 and closing['complete'] and closing['nodes'][0]['items'] == 1


def test_scalar_body_size_does_not_grow_checkpoint_or_parser_memory():
    document = '{"error":'+json.dumps('😀\\"\n'*150000, ensure_ascii=True)+'}'
    state, nodes, largest = parser.initial(), [], 0
    tracemalloc.start()
    try:
        for _ in range(len(document)//parser.MAX_CHUNK+10):
            chunk = document[state['offset']:state['offset']+parser.MAX_CHUNK]
            step = parser.advance(state, chunk, eof=state['offset']+len(chunk) == len(document))
            state = parser.restore(parser.checkpoint(step['state']))
            largest = max(largest, len(parser.checkpoint(state)))
            nodes.extend(step['nodes'])
            if step['complete']: break
        else: pytest.fail('Large scalar did not finish')
        _, peak = tracemalloc.get_traced_memory()
    finally: tracemalloc.stop()
    assert largest < 2048 and len(nodes) == 2
    assert peak < 2_000_000
    assert nodes[0]['end']-nodes[0]['start'] > 2_000_000


def test_string_keys_escape_and_depth_have_explicit_bounded_limits():
    value = {'😀'*parser.MAX_KEY: 1}
    for ascii_only in (True, False):
        document = json.dumps(value, ensure_ascii=ascii_only)
        assert reconstruct(document, spans(document, chunk_size=1)) == value
    with pytest.raises(parser.InvalidArchiveJSON, match='member name'):
        spans(json.dumps({'x'*(parser.MAX_KEY+1): 1}), chunk_size=1)
    document = '['*parser.MAX_DEPTH+'0'+']'*parser.MAX_DEPTH
    assert spans(document, chunk_size=5)[0]['kind'] == 'array'
    with pytest.raises(parser.InvalidArchiveJSON, match='nesting'):
        spans('['*(parser.MAX_DEPTH+1)+'0'+']'*(parser.MAX_DEPTH+1), chunk_size=5)


@pytest.mark.parametrize('changes', [dict(v=True), dict(v=99), dict(sequence=-1), dict(offset=-1),
    dict(offset=2**31), dict(root_done=True), dict(started=True), dict(lex=[]), dict(stack={}),
    dict(extra='unsupported'), dict(lex={'kind': []})])
def test_unknown_or_malformed_checkpoint_is_not_repaired_or_guessed(changes):
    state = dict(parser.initial(), **changes)
    with pytest.raises(parser.InvalidArchiveJSON): parser.restore(json.dumps(state))


def test_checkpoint_limits_and_duplicate_fields_and_no_body_state_are_enforced():
    with pytest.raises(parser.InvalidArchiveJSON): parser.restore('x'*(parser.MAX_CHECKPOINT+1))
    with pytest.raises(parser.InvalidArchiveJSON): parser.restore('{"v":1,"v":1}')
    state = parser.advance(parser.initial(), '{"key":"a long value', eof=False)['state']
    raw = parser.checkpoint(state)
    assert 'a long value' not in raw and parser.restore(raw) == state


@pytest.mark.parametrize('options', [dict(max_chars=0), dict(max_chars=True), dict(max_chars=8193),
    dict(max_nodes=0), dict(max_nodes=True), dict(max_nodes=513), dict(eof=1)])
def test_invalid_budget_never_mutates_input(options):
    state = parser.initial()
    with pytest.raises(ValueError): parser.advance(state, '{}', **options)
    assert state == parser.initial()


@pytest.mark.parametrize('deadline', [True, float('nan'), float('inf'), 'later', [], 10**400])
def test_invalid_deadline_is_rejected_instead_of_disabling_the_budget(deadline):
    with pytest.raises(ValueError): parser.advance(parser.initial(), '{}', deadline=deadline)


def test_duplicate_member_occurrences_are_preserved_not_overwritten_by_the_indexer():
    document = '{"a":1,"a":2}'
    nodes = spans(document, chunk_size=1, max_nodes=1)
    assert nodes[0]['items'] == 2
    assert [node['key'] for node in nodes[1:]] == ['a', 'a']
    assert [document[node['start']:node['end']] for node in nodes[1:]] == ['1', '2']


@pytest.mark.parametrize('document', ['"\\ud83d\\ude00"', '"\\ud83d"', '"\\ude00"', '"\\ud83d\\ud83d\\ude00"',
    '"\\ud83dX"', '"\\ud83d\\n"', '"\\ud83d😀"', '"\ud83d\\ude00"', '"\\ud83d\ude00"', '"\ud83d\ude00"'])
def test_decoded_character_counts_match_json_without_retaining_string_values(document):
    nodes = spans(document, chunk_size=1, max_nodes=1)
    assert nodes[0]['chars'] == len(json.loads(document))


def test_deadline_leaves_a_restartable_prefix_and_never_claims_unread_eof():
    state = parser.initial()
    step = parser.advance(state, '{}', eof=True, deadline=time.monotonic()-1)
    assert step['state'] == state and not step['nodes'] and not step['consumed'] and not step['complete']
    assert parser.advance(step['state'], '{}', eof=True)['complete']


def test_deterministic_random_json_shapes_have_identical_index_across_restart_boundaries():
    rng = random.Random(640058)
    def value(depth):
        choices = [None, bool(rng.randrange(2)), rng.randrange(-2**60, 2**60), 'á😀\\"\n'*rng.randrange(8)]
        if depth:
            choices += [[value(depth-1) for _ in range(rng.randrange(4))],
                {f'key-{i}': value(depth-1) for i in range(rng.randrange(4))}]
        return rng.choice(choices)
    for _ in range(45):
        expected = value(3)
        document = json.dumps(expected, ensure_ascii=rng.choice([True, False]))
        nodes = spans(document, chunk_size=rng.randrange(1, 15), max_nodes=rng.randrange(1, 5))
        assert reconstruct(document, nodes) == expected
