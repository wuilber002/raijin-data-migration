"""Bounded object batches for the read-only import preview.

The submitted list itself is still parsed in memory and the calculation still
uses the HTTP transaction. Snapshot isolation is established by the managed
HTTP caller on PostgreSQL; direct calls do not prove consistent input.
"""
import hashlib
import json
import math
import time
from contextlib import contextmanager

from fastapi import HTTPException
from sqlalchemy import event, text
from sqlalchemy.engine import Engine

MAX_SECONDS=120


def open_snapshot(session):
    """Use one bounded, read-only PostgreSQL snapshot without resetting callers."""
    bind=session.get_bind()
    if bind.dialect.name!='postgresql':return None
    if session.in_transaction() or not isinstance(bind,Engine):
        raise HTTPException(503,detail='A prévia gerenciada exige uma transação própria de leitura; tente novamente.')
    return session.connection(execution_options={'isolation_level':'REPEATABLE READ','postgresql_readonly':True})


@contextmanager
def statement_budget(connection,deadline):
    """Bound each SQL statement to the remaining budget without weakening DB policy.

    Timeouts are rounded up to whole seconds, updated at most once per second,
    and never exceed a nonzero server-configured timeout. The hook belongs only
    to this connection and is removed even on cancellation or exceptions.
    """
    if connection is None:
        yield
        return
    baseline=int(connection.scalar(text("SELECT setting FROM pg_settings WHERE name='statement_timeout'")))
    configured=None
    def before_execute(_connection,cursor,_statement,_params,_context,_executemany):
        nonlocal configured
        remaining=deadline-time.monotonic()
        if remaining<=0:
            raise HTTPException(503,detail='A prévia excedeu o orçamento de leitura; reduza a lista e tente novamente.')
        timeout_ms=max(1,math.ceil(remaining)*1000)
        if baseline>0:timeout_ms=min(timeout_ms,baseline)
        if configured!=timeout_ms:
            cursor.execute(f"SET LOCAL statement_timeout='{timeout_ms}ms'")
            configured=timeout_ms
    event.listen(connection,'before_cursor_execute',before_execute)
    try:yield
    finally:event.remove(connection,'before_cursor_execute',before_execute)


class _JsonArrayDigest:
    """Match import_discovery.digest(list) without retaining its elements."""
    def __init__(self):
        self._digest=hashlib.sha256(b'[')
        self._first=True

    def add(self,value):
        if not self._first:self._digest.update(b',')
        self._first=False
        self._digest.update(json.dumps(value,ensure_ascii=False,separators=(',',':'),sort_keys=True).encode())

    def finish(self):
        digest=self._digest.copy();digest.update(b']');return digest.hexdigest()


def calculate(session,source,payload,*,deadline=None):
    from app import express_import, main
    express = express_import.Preview(source, payload) if payload.pipeline_priority == 0 else None
    # Preserve the same draft validation as the legacy planning function.
    main.import_discovery.validate(session,source,payload)
    keys,duplicates=main.parse_prioritized_wave_import(payload.content,source.s3_bucket)
    selected_class=main.require_discovered_storage_class(session,source.id,payload.storage_class)
    missing_hash=_JsonArrayDigest();accepted_hash=_JsonArrayDigest()
    missing_count=unavailable_count=filtered_count=objects=total_bytes=waves=oversized=0
    missing_examples=[];unavailable_examples=[];filtered_examples=[];classes={}
    current_bytes=current_count=0
    ceiling = min(payload.max_bytes, express_import.TB) if express else payload.max_bytes
    for offset in range(0,len(keys),main.PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK):
        if deadline is not None and time.monotonic()>=deadline:
            raise HTTPException(503,detail='A prévia excedeu o orçamento de leitura; reduza a lista e tente novamente.')
        selected,missing,unavailable,filtered=main.prioritized_wave_import_selection(session,source.id,
            keys[offset:offset+main.PRIORITIZED_WAVE_IMPORT_QUERY_CHUNK],storage_class=selected_class,
            discovery_draft_id=payload.discovery_draft_id,preview_only=True,express=express is not None)
        for key in missing:
            missing_count+=1;missing_hash.add(key)
            if len(missing_examples)<10:missing_examples.append(key)
        for row in unavailable:
            unavailable_count+=1
            if len(unavailable_examples)<10:unavailable_examples.append(dict(key=row.object_key,state=row.state,wave_id=row.wave_id))
        for row in filtered:
            filtered_count+=1
            if len(filtered_examples)<10:filtered_examples.append(dict(key=row.object_key,storage_class=row.storage_class or 'UNKNOWN'))
        for row in selected:
            if express:
                express.add(row)
            objects+=1;total_bytes+=row.size_bytes
            accepted_hash.add([row.id,row.object_key,row.version_id,row.etag,int(row.size_bytes or 0)])
            storage_class=str(row.storage_class or 'UNKNOWN').upper()
            entry=classes.setdefault(storage_class,dict(objects=0,bytes=0))
            entry['objects']+=1;entry['bytes']+=int(row.size_bytes or 0)
            if row.size_bytes>ceiling:
                if current_count:waves+=1;current_bytes=current_count=0
                waves+=1;oversized+=1
            else:
                if current_count and (current_bytes+row.size_bytes>ceiling
                                      or express and current_count >= express_import.MAX_FILES):
                    waves+=1;current_bytes=current_count=0
                current_bytes+=row.size_bytes;current_count+=1
        if deadline is not None and time.monotonic()>=deadline:
            raise HTTPException(503,detail='A prévia excedeu o orçamento de leitura; reduza a lista e tente novamente.')
    if current_count:waves+=1
    result = dict(objects=objects,bytes=total_bytes,estimated_waves=waves,
        storage_classes=[dict(storage_class=name,**value) for name,value in sorted(classes.items())],
        oversized_objects=oversized,duplicates_ignored=duplicates,missing=missing_count,
        missing_digest=missing_hash.finish(),accepted_digest=accepted_hash.finish(),missing_examples=missing_examples,
        unavailable=unavailable_count,unavailable_examples=unavailable_examples,
        filtered_out=filtered_count,filtered_out_examples=filtered_examples)
    if express:
        result['express'] = express.result(result)
    return result
