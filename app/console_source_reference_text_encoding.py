"""Lossless bounded JSON encoding of the ORIGINAL two decision fields.

One deterministic unit returns at most 6144 ASCII characters, never a joined
decision string. A caller must persist the returned checkpoint atomically with
its canonical-artifact comparison. This encoder itself grants no certificate.
"""
import json

from app import console_source_completion_originals as originals
from app import console_source_reference_idle as idle

VERSION = 1
CHARS_PER_UNIT = 512
FIELDS = ('autoscale_reason','host_capacity_reason')  # canonical JSON key order
MODES = {'PREFIX','VALUE','CONTENT','QUOTE','NEXT','END','DONE'}
KEYS = {'protocol','batch_id','source_id','wave_id','declared','field','mode',
    'offset','inner','field_bytes','chars'}


def validate(state):
    if (not isinstance(state,dict) or set(state)!=KEYS
            or type(state['protocol']) is not int or state['protocol']!=VERSION
            or not originals._integer(state['batch_id'],minimum=1)
            or not originals._integer(state['source_id'],minimum=1)
            or state['wave_id'] is not None and not originals._integer(state['wave_id'],minimum=1)
            or not isinstance(state['declared'],list) or len(state['declared'])!=2
            or any(value is not None and not originals._integer(value,maximum=2**31-1) for value in state['declared'])
            or not originals._integer(state['field'],maximum=1) or state['mode'] not in MODES
            or not originals._integer(state['offset'],maximum=2**31-1)
            or state['offset']%originals.PART_CHARS
            or not originals._integer(state['inner'],maximum=originals.PART_CHARS-1)
            or not originals._integer(state['field_bytes'],maximum=state['declared'][state['field']] or 0)
            or not originals._integer(state['chars'],maximum=6*sum(value or 0 for value in state['declared'])+128)):
        raise ValueError('Invalid original decision encoding checkpoint')
    consumed=state['offset']+state['inner']
    if (state['mode'] in {'PREFIX','VALUE'} and (consumed or state['field_bytes'])
            or state['mode'] in {'PREFIX','VALUE'} and state['field']==0 and (
                (state['chars']==0)!=(state['mode']=='PREFIX'))
            or state['mode']=='CONTENT' and (state['declared'][state['field']] is None
                or not consumed<=state['field_bytes']<=4*consumed)
            or state['mode'] in {'QUOTE','NEXT','END','DONE'} and state['field_bytes']!=(state['declared'][state['field']] or 0)
            or state['mode'] in {'END','DONE'} and state['field']!=1):
        raise ValueError('Incoherent original decision encoding progress')
    return dict(state,declared=list(state['declared']))


def start(batch):
    return validate(dict(protocol=VERSION,batch_id=batch['id'],source_id=batch['source_id'],wave_id=batch['wave_id'],
        declared=[batch[field+'_bytes'] for field in FIELDS],field=0,mode='PREFIX',offset=0,inner=0,field_bytes=0,chars=0))


def step(checkpoint, read):
    """read(field, offset) returns ONE checked original journal fragment.

    Neither input checkpoint nor an external buffer is mutated. Repeating an
    uncommitted unit is exact; each character is escaped independently so a
    boundary cannot split a surrogate pair generated from one Unicode scalar.
    """
    state=validate(checkpoint)
    if state['mode']=='DONE':raise ValueError('Original decision encoding already complete')
    field=FIELDS[state['field']]
    mode=state['mode']
    value=''
    if mode=='PREFIX':
        value=('{' if state['field']==0 else ',')+json.dumps(field)+':'
        state['mode']='VALUE'
    elif mode in {'VALUE','CONTENT'}:
        batch=dict(id=state['batch_id'],wave_id=state['wave_id'])
        raw,following=idle._part(read(field,state['offset']),batch,state['source_id'],field,state['offset'])
        declared=state['declared'][state['field']]
        if (raw is None)!=(declared is None):raise ValueError('Original decision NULL metadata changed')
        if mode=='VALUE':
            value='null' if raw is None else '"'
            state['mode']='NEXT' if raw is None else 'CONTENT'
        else:
            if raw is None or state['inner']>len(raw) or state['inner']==len(raw) and raw:
                raise ValueError('Original decision character cursor changed')
            chunk=raw[state['inner']:state['inner']+CHARS_PER_UNIT]
            value=json.dumps(chunk,ensure_ascii=True)[1:-1]
            state['inner']+=len(chunk)
            state['field_bytes']+=len(chunk.encode('utf-8'))
            if state['inner']==len(raw):
                state['inner']=0
                if following is None:
                    if state['field_bytes']!=declared:raise ValueError('Original decision tail missing')
                    state['mode']='QUOTE'
                else:
                    if state['field_bytes']>=declared:raise ValueError('Original decision continuation invalid')
                    state['offset']=following
    elif mode=='QUOTE':value='"';state['mode']='NEXT'
    elif mode=='NEXT':
        if state['field']==0:state.update(field=1,mode='PREFIX',offset=0,inner=0,field_bytes=0)
        else:state['mode']='END'
    elif mode=='END':value='}';state['mode']='DONE'
    if not value.isascii() or len(value)>12*CHARS_PER_UNIT:raise ValueError('Original encoding unit exceeded')
    state['chars']+=len(value)
    return dict(checkpoint=validate(state),body=value,done=state['mode']=='DONE')
