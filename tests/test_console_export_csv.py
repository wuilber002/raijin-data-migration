"""Pure bounded CSV encoding; snapshot/ownership belongs to its caller."""
from copy import deepcopy
import csv
import io
import json

import pytest

from app import console_export_csv as encoding


@pytest.mark.parametrize('fields',[
    [],[''],['',''],['0','123456789012',str(2**63-1)],
    ['comma,value','"quoted"','line\nbreak','carriage\rreturn','\r\n'],
    ['😀漢字é','e\u0301','back\\slash','/logs/'],['=1+1','+100','@name','-42'],
    ['"'*10001,'😀'*20000,'tail 🥷'],
    ['{"tags":'+json.dumps('x😀"\n'*10000,ensure_ascii=True)+'}','']])
@pytest.mark.parametrize('part',[1,97,2048])
@pytest.mark.parametrize('line_ending',['\n','\r\n'])
def test_exact_quote_all_csv_survives_part_boundaries_restart_and_uncommitted_retry(fields,part,line_ending):
    requests=[]
    def read(field,offset,limit):
        requests.append((field,offset,limit))
        return fields[field][offset:offset+min(limit,part)]
    checkpoint=encoding.start(list(map(len,fields)),line_ending=line_ending);output=[]
    for _ in range(200000):
        before=deepcopy(checkpoint)
        result=encoding.step(checkpoint,read)
        assert checkpoint==before
        assert result==encoding.step(checkpoint,read)
        assert len(result['body'])<=encoding.OUTPUT_BYTES
        output.append(result['body'])
        checkpoint=json.loads(json.dumps(result['checkpoint']))
        assert len(json.dumps(checkpoint))<2048
        if result['done']:break
    else:pytest.fail('Bounded CSV encoder did not terminate')
    text=b''.join(output).decode('utf-8')
    expected=io.StringIO(newline='');csv.writer(expected,quoting=csv.QUOTE_ALL,lineterminator=line_ending).writerow(fields)
    assert text==expected.getvalue()
    previous=csv.field_size_limit()
    try:
        csv.field_size_limit(max(previous,max(map(len,fields),default=0)+1))
        assert list(csv.reader(io.StringIO(text,newline='')))==[fields]
    finally:csv.field_size_limit(previous)
    assert all(1<=limit<=encoding.CHARS for _field,_offset,limit in requests)
    with pytest.raises(ValueError,match='complete'):encoding.step(checkpoint,read)


@pytest.mark.parametrize('change',[
    dict(protocol=True),dict(protocol=3),dict(lengths=[False]),dict(lengths=[-1]),
    dict(lengths=[2**63]),dict(lengths=[0]*65),dict(lengths='1'),dict(field=True),dict(field=2),
    dict(offset=-1),dict(offset=1),dict(phase='FUTURE'),dict(phase=[]),dict(phase='EMPTY'),dict(phase='DONE'),
    dict(phase='CLOSE'),dict(extra=1),dict(line_ending='\r'),dict(line_ending=''),
    dict(line_ending=None),dict(line_ending=True),dict(line_ending=[]),dict(line_ending='\nINJECT')])
def test_unknown_or_incoherent_checkpoint_cannot_be_resumed(change):
    with pytest.raises(ValueError):encoding.validate(dict(encoding.start([5]),**change))


@pytest.mark.parametrize('fragment',[None,'','x'*2049,'\ud800','\x00',b'not text',0])
def test_missing_oversized_or_invalid_unicode_fragment_fails_without_advancing_checkpoint(fragment):
    state=encoding.step(encoding.start([2049]),lambda *_:pytest.fail('OPEN must not read data'))['checkpoint']
    before=deepcopy(state)
    with pytest.raises(ValueError):encoding.step(state,lambda *_:fragment)
    assert state==before


def test_zero_length_fields_do_not_read_live_data_or_invent_null_text():
    state=encoding.start([0,0]);output=[]
    for _ in range(4):
        result=encoding.step(state,lambda *_:pytest.fail('Empty frozen fields need no body read'))
        state=result['checkpoint'];output.append(result['body'])
    assert result['done'] and b''.join(output)==b'"",""\n'


@pytest.mark.parametrize('fields',[[],[''],['a"b','line\r\nbreak','😀'*4096]])
def test_legacy_v1_checkpoint_retains_lf_and_protocol_without_relabelling(fields):
    state=dict(protocol=1,lengths=list(map(len,fields)),field=0,offset=0,
        phase='OPEN' if fields else 'EMPTY')
    bodies=[]
    while True:
        result=encoding.step(state,lambda field,offset,limit:fields[field][offset:offset+limit])
        state=json.loads(json.dumps(result['checkpoint']));bodies.append(result['body'])
        assert state['protocol']==1 and 'line_ending' not in state
        if result['done']:break
    expected=io.StringIO(newline='')
    csv.writer(expected,quoting=csv.QUOTE_ALL,lineterminator='\n').writerow(fields)
    assert b''.join(bodies)==expected.getvalue().encode('utf-8')


def test_checkpoint_cannot_silently_change_dialect_by_switching_protocol():
    state=encoding.start([0],line_ending='\r\n')
    with pytest.raises(ValueError):encoding.validate(dict(state,protocol=1))
    del state['line_ending']
    with pytest.raises(ValueError):encoding.validate(state)
