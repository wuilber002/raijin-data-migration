"""Bounded lossless CSV row encoding for explicit background exports.

One step reads at most CHARS from ONE already frozen field and emits at most
OUTPUT_BYTES UTF-8 bytes. The caller must atomically persist output/checkpoint;
this codec neither captures live data nor certifies a snapshot. It must not be
used to make an unfenced source reader appear to be an immutable export.

All cells are quoted (csv.QUOTE_ALL). Column order, values, embedded newlines
and integer text are preserved. NULL is represented by a zero-length field,
as in the existing CSV writers. No formula escaping or lossy text conversion.
"""

VERSION=1
FIELDS=64
CHARS=2048
OUTPUT_BYTES=4*CHARS
PHASES={'EMPTY','OPEN','DATA','CLOSE','DONE'}
KEYS={'protocol','lengths','field','offset','phase'}


def _integer(value,maximum=2**63-1):
    return type(value) is int and 0<=value<=maximum


def validate(checkpoint):
    if (not isinstance(checkpoint,dict) or set(checkpoint)!=KEYS
            or type(checkpoint['protocol']) is not int or checkpoint['protocol']!=VERSION
            or not isinstance(checkpoint['lengths'],list) or len(checkpoint['lengths'])>FIELDS
            or any(not _integer(length) for length in checkpoint['lengths'])
            or not _integer(checkpoint['field'],len(checkpoint['lengths']))
            or not _integer(checkpoint['offset']) or not isinstance(checkpoint['phase'],str)
            or checkpoint['phase'] not in PHASES):
        raise ValueError('Unknown CSV encoding checkpoint')
    lengths=checkpoint['lengths'];field=checkpoint['field'];offset=checkpoint['offset'];phase=checkpoint['phase']
    if (phase=='EMPTY' and (lengths or field or offset)
            or phase=='DONE' and (field!=len(lengths) or offset)
            or phase in {'OPEN','DATA','CLOSE'} and (field>=len(lengths)
                or phase=='OPEN' and offset!=0
                or phase=='DATA' and not 0<=offset<lengths[field]
                or phase=='CLOSE' and offset!=lengths[field])):
        raise ValueError('Incoherent CSV encoding progress')
    return dict(checkpoint,lengths=list(lengths))


def start(lengths):
    """Character lengths of the frozen, explicitly formatted string fields."""
    if not isinstance(lengths,list):raise ValueError('CSV field lengths must be a list')
    return validate(dict(protocol=VERSION,lengths=list(lengths),field=0,offset=0,phase='OPEN' if lengths else 'EMPTY'))


def step(checkpoint,read):
    """read(field, offset, limit) returns a checked frozen Unicode fragment.

    Short nonempty fragments are accepted at immutable part boundaries. An
    absent/empty early fragment, oversized page or invalid Unicode fails closed.
    Retrying the same uncommitted checkpoint emits exactly the same bytes.
    """
    state=validate(checkpoint);phase=state['phase'];body=''
    if phase=='DONE':raise ValueError('CSV encoding already complete')
    if phase=='EMPTY':body='\n';state['phase']='DONE'
    elif phase=='OPEN':
        body='"';state['phase']='DATA' if state['lengths'][state['field']] else 'CLOSE'
    elif phase=='DATA':
        remaining=state['lengths'][state['field']]-state['offset']
        limit=min(CHARS,remaining)
        fragment=read(state['field'],state['offset'],limit)
        if not isinstance(fragment,str) or not 0<len(fragment)<=limit:
            raise ValueError('Missing or oversized frozen CSV fragment')
        if '\x00' in fragment:raise ValueError('CSV fields cannot contain NUL')
        body=fragment.replace('"','""');state['offset']+=len(fragment)
        if state['offset']==state['lengths'][state['field']]:state['phase']='CLOSE'
    else:
        state.update(field=state['field']+1,offset=0)
        state['phase']='DONE' if state['field']==len(state['lengths']) else 'OPEN'
        body='"\n' if state['phase']=='DONE' else '",'
    try:encoded=body.encode('utf-8')
    except UnicodeEncodeError as error:raise ValueError('Invalid frozen CSV Unicode') from error
    if len(encoded)>OUTPUT_BYTES:raise ValueError('CSV encoding unit exceeded its byte budget')
    return dict(checkpoint=validate(state),body=encoded,done=state['phase']=='DONE')
