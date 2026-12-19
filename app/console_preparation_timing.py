"""Bounded, exclusive Root phase timings; never SQL text or object data.

Times include database waits and nested savepoint attempts, not just CPU or
committed rows. A failed sample is explicit and never counts applied objects.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import math
import time

from sqlalchemy import event

PHASES = frozenset({'root_setup','scheduling','flight_scope','source_selection','inventory_copy',
    'catalog_probes','input_fetch','input_apply','input_flush','input_indexes',
    'input_inventory','auxiliary_work','publication','panel_work','checkpoint',
    'pending_checks','transaction_finish'})
# Optional drill-downs are subsets of the existing exclusive parent phases.
# Never add their seconds to the parent totals, or mistake executions for rows.
DETAILS = dict(flush_capture='input_flush', flush_membership='input_flush',
    flush_cells='input_flush', flush_ledger='input_flush', flush_auxiliary='input_flush',
    indexes_vectors='input_indexes', indexes_cost_units='input_indexes',
    indexes_cost_frames='input_indexes', indexes_cost_parents='input_indexes',
    indexes_cost_publications='input_indexes',
    indexes_facts='input_indexes', indexes_failures='input_indexes',
    indexes_reports='input_indexes', indexes_tasks='input_indexes', indexes_queue='input_indexes')
_active = ContextVar('console_preparation_timing', default=None)


class Trace:
    def __init__(self, clock=time.monotonic):
        self.clock=clock
        self.current='root_setup'
        self.previous=clock()
        self.seconds={}
        self.sql_calls={}
        self.connections=set()
        self.finished=False
        self.detail_seconds={}
        self.detail_sql_calls={}
        self.detail_current=None
        self.detail_previous=self.previous
        self.capture_lock_started=None
        self.capture_lock_seconds=None

    def switch_detail(self, name, instant=None):
        instant=self.clock() if instant is None else instant
        if self.detail_current and DETAILS[self.detail_current]==self.current:
            elapsed=max(0.,instant-self.detail_previous)
            if math.isfinite(elapsed):
                self.detail_seconds[self.detail_current]=self.detail_seconds.get(self.detail_current,0.)+elapsed
        self.detail_previous,self.detail_current=instant,name

    def switch(self, name):
        if name not in PHASES or self.finished:return
        instant=self.clock()
        self.switch_detail(self.detail_current,instant)
        elapsed=max(0.,instant-self.previous)
        if math.isfinite(elapsed):
            self.seconds[self.current]=self.seconds.get(self.current,0.)+elapsed
        self.previous,self.current=instant,name

    def snapshot(self, *, outcome='RETURNED'):
        if not self.finished:
            self.switch(self.current)
            self.finished=True
        result=dict(protocol=1,outcome=outcome,seconds={k:round(v,6) for k,v in self.seconds.items()},
            sql_calls=dict(self.sql_calls))
        if self.detail_seconds or self.detail_sql_calls:
            result['details']=dict(seconds={k:round(v,6) for k,v in self.detail_seconds.items()},
                sql_calls=dict(self.detail_sql_calls))
        if self.capture_lock_seconds is not None:
            result['capture_lock_upper_bound_seconds']=round(self.capture_lock_seconds,6)
        return result


@contextmanager
def capture():
    existing=_active.get()
    if existing is not None:
        yield existing
        return
    trace=Trace()
    token=_active.set(trace)
    try:yield trace
    finally:_active.reset(token)


def phase(name):
    trace=_active.get()
    if trace is not None:trace.switch(name)


def capture_lock_candidate():
    """Start immediately before a locking query, with no database work."""
    trace=_active.get()
    return trace.clock() if trace is not None and trace.capture_lock_started is None else None


def capture_lock_acquired(candidate, row_count):
    trace=_active.get()
    if trace is not None and candidate is not None and row_count and trace.capture_lock_started is None:
        trace.capture_lock_started=candidate


def capture_lock_released():
    trace=_active.get()
    if trace is not None and trace.capture_lock_started is not None and trace.capture_lock_seconds is None:
        trace.capture_lock_seconds=max(0.,trace.clock()-trace.capture_lock_started)


def call(name, function, *args, **kwargs):
    trace=_active.get()
    if trace is None or name not in PHASES:return function(*args,**kwargs)
    previous=trace.current
    trace.switch(name)
    try:return function(*args,**kwargs)
    finally:trace.switch(previous)


def detail_call(name, function, *args, **kwargs):
    """Fixed-name subset of a parent phase, with exception-safe restoration."""
    trace=_active.get()
    if trace is None or trace.finished or DETAILS.get(name)!=trace.current:
        return function(*args,**kwargs)
    previous=trace.detail_current
    trace.switch_detail(name)
    try:return function(*args,**kwargs)
    finally:trace.switch_detail(previous)


@contextmanager
def observe(connection):
    trace=_active.get()
    if trace is None or connection in trace.connections:
        yield
        return
    def count(_connection,_cursor,_statement,_parameters,_context,_many):
        # One DBAPI execution, including executemany; never a row count.
        if trace.finished:return
        name=trace.current
        trace.sql_calls[name]=trace.sql_calls.get(name,0)+1
        detail=trace.detail_current
        if detail and DETAILS[detail]==name:
            trace.detail_sql_calls[detail]=trace.detail_sql_calls.get(detail,0)+1
    trace.connections.add(connection)
    event.listen(connection,'before_cursor_execute',count)
    try:yield
    finally:
        event.remove(connection,'before_cursor_execute',count)
        trace.connections.remove(connection)


def valid(value):
    if not isinstance(value,dict) or type(value.get('protocol')) is not int or value['protocol']!=1:return False
    if value.get('outcome','RETURNED') not in ('RETURNED','FAILED'):return False
    bound=value.get('capture_lock_upper_bound_seconds')
    try:
        if bound is not None and (type(bound) not in (int,float) or not math.isfinite(bound) or bound<0):return False
    except OverflowError:return False
    groups=[(value,PHASES)]
    if 'details' in value:
        if not isinstance(value['details'],dict) or set(value['details'])!={'seconds','sql_calls'}:return False
        groups.append((value['details'],DETAILS))
    for group,allowed in groups:
        for name in ('seconds','sql_calls'):
            values=group.get(name)
            if not isinstance(values,dict) or not values.keys()<=set(allowed):return False
            try:
                if any(type(v) not in (int,float) or not math.isfinite(v) or v<0
                        or name=='sql_calls' and type(v) is not int for v in values.values()):return False
            except OverflowError:return False
    return True
