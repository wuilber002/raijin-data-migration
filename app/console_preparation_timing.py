"""Bounded, exclusive Root phase timings; never SQL text or object data.

Times include database waits and nested savepoint attempts, not just CPU or
committed rows. A failed sample is explicit and never counts applied objects.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import math
import time

from sqlalchemy import event

PHASES = frozenset({'root_setup','scheduling','source_selection','inventory_copy',
    'catalog_probes','input_fetch','input_apply','input_flush','input_indexes',
    'input_inventory','auxiliary_work','publication','panel_work','checkpoint',
    'pending_checks','transaction_finish'})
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

    def switch(self, name):
        if name not in PHASES or self.finished:return
        instant=self.clock()
        elapsed=max(0.,instant-self.previous)
        if math.isfinite(elapsed):
            self.seconds[self.current]=self.seconds.get(self.current,0.)+elapsed
        self.previous,self.current=instant,name

    def snapshot(self, *, outcome='RETURNED'):
        if not self.finished:
            self.switch(self.current)
            self.finished=True
        return dict(protocol=1,outcome=outcome,seconds={k:round(v,6) for k,v in self.seconds.items()},
            sql_calls=dict(self.sql_calls))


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


def call(name, function, *args, **kwargs):
    trace=_active.get()
    if trace is None or name not in PHASES:return function(*args,**kwargs)
    previous=trace.current
    trace.switch(name)
    try:return function(*args,**kwargs)
    finally:trace.switch(previous)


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
    trace.connections.add(connection)
    event.listen(connection,'before_cursor_execute',count)
    try:yield
    finally:
        event.remove(connection,'before_cursor_execute',count)
        trace.connections.remove(connection)


def valid(value):
    if not isinstance(value,dict) or type(value.get('protocol')) is not int or value['protocol']!=1:return False
    if value.get('outcome','RETURNED') not in ('RETURNED','FAILED'):return False
    for name in ('seconds','sql_calls'):
        values=value.get(name)
        if not isinstance(values,dict) or not values.keys()<=PHASES:return False
        try:
            if any(type(v) not in (int,float) or not math.isfinite(v) or v<0
                    or name=='sql_calls' and type(v) is not int for v in values.values()):return False
        except OverflowError:return False
    return True
