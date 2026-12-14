"""Portable SQL predicate matching the regional control-bucket name rule."""
from sqlalchemy import Boolean
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.functions import FunctionElement


class valid_control_bucket(FunctionElement):
    type = Boolean()
    inherit_cache = True


@compiles(valid_control_bucket, 'postgresql')
def _postgres(element, compiler, **kwargs):
    bucket = compiler.process(list(element.clauses)[0], **kwargs)
    alnum = 'abcdefghijklmnopqrstuvwxyz0123456789'
    allowed = alnum + '.-'
    return (f"(length({bucket}) BETWEEN 3 AND 63 AND translate({bucket}, '{allowed}', '') = '' "
            f"AND strpos('{alnum}', left({bucket}, 1)) > 0 "
            f"AND strpos('{alnum}', right({bucket}, 1)) > 0)")


@compiles(valid_control_bucket, 'sqlite')
def _sqlite(element, compiler, **kwargs):
    bucket = compiler.process(list(element.clauses)[0], **kwargs)
    return (f"(length({bucket}) BETWEEN 3 AND 63 AND instr({bucket}, char(0)) = 0 "
            f"AND {bucket} NOT GLOB '*[^a-z0-9.-]*' "
            f"AND substr({bucket}, 1, 1) GLOB '[a-z0-9]' "
            f"AND substr({bucket}, -1, 1) GLOB '[a-z0-9]')")
