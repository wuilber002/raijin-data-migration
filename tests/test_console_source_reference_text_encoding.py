"""The paid encoder is byte-exact, restartable and does not collect strings."""
from copy import deepcopy
import json

import pytest

from app import console_source_reference_text_encoding as encoding


def inputs(values):
    batch=dict(id=7,source_id=3,wave_id=9,**{field+'_bytes':len(value.encode('utf-8')) if value is not None else None
        for field,value in values.items()})
    def read(field,offset):
        value=values[field]
        if value is None:body=None;following=None
        else:
            body=value[offset:offset+8192]
            following=offset+8192 if len(value)>offset+8192 else None
        return dict(batch_id=7,source_id=3,wave_id=9,field=field,offset=offset,body=body,next_offset=following)
    return encoding.start(batch),read


@pytest.mark.parametrize('host,reason',[
    (None,None),('',None),(None,''),('',''),('"\\\n\r\t\b\f\x00','é😀漢字/'),
    ('a'*8191+'😀'+'b'*8193,'\\'*8192),('😀'*20000,'漢字\n"'*5000),
    ('tail 😀','x'*32769)])
def test_complete_encoding_equals_canonical_json_with_bounded_deterministic_units(host,reason):
    values=dict(host_capacity_reason=host,autoscale_reason=reason)
    state,read=inputs(values)
    output=[]
    for tick in range(2000):
        before=deepcopy(state)
        result=encoding.step(state,read)
        assert state==before
        assert result==encoding.step(state,read)  # rollback/retry is identical
        assert result['body'].isascii() and len(result['body'])<=6144
        output.append(result['body'])
        state=json.loads(json.dumps(result['checkpoint']))  # durable restart every unit
        assert state['chars']==sum(map(len,output))
        if result['done']:break
    else:pytest.fail('Encoding did not terminate')
    assert ''.join(output)==json.dumps(values,ensure_ascii=True,sort_keys=True,separators=(',',':'))
    with pytest.raises(ValueError,match='already complete'):encoding.step(state,read)


@pytest.mark.parametrize('change',[dict(protocol=True),dict(protocol=2),dict(field=2),dict(batch_id=True),
    dict(offset=1),dict(inner=8192),dict(chars=1),dict(mode='FUTURE'),dict(field_bytes=1),
    dict(declared=[0,False]),dict(mode='CONTENT',declared=[None,0]),dict(mode='DONE')])
def test_unknown_or_incoherent_encoder_checkpoint_cannot_be_resumed(change):
    state,_=inputs(dict(host_capacity_reason='',autoscale_reason=''))
    with pytest.raises(ValueError):encoding.validate(dict(state,**change))


@pytest.mark.parametrize('change',[dict(source_id=4),dict(batch_id=8),dict(wave_id=None),
    dict(field='reason'),dict(offset=1),dict(body=None),dict(body='truncated'),dict(next_offset=5)])
def test_original_identity_null_and_tail_are_verified(change):
    state,read=inputs(dict(host_capacity_reason=None,autoscale_reason='original'))
    state=encoding.step(state,read)['checkpoint']
    def corrupt(field,offset):return dict(read(field,offset),**change)
    with pytest.raises(ValueError):
        # VALUE checks identity/NULL; CONTENT checks total bytes before EOF.
        for _ in range(4):state=encoding.step(state,corrupt)['checkpoint']
