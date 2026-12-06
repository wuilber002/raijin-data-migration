"""Bounded transport of one large text cell from the SAME native snapshot.

Detailed providers will use batched inline rows for the common case. This is
their overflow path, not one metadata query per ordinary CSV cell. No complete
Text value crosses the driver and no durable Root directory/body copy is made.

PostgreSQL can inspect/detoast the original while computing lengths/quote flags
or UTF-8 substrings. These are NOT constant-time byte-range reads or a bound on
server memory/IO; the dedicated snapshot's SQL timeout/limits still apply.
"""

from dataclasses import dataclass

from sqlalchemy import Text, cast, func, literal, or_, select
from sqlalchemy.sql.selectable import Select

from app.console_export_pg_snapshot import Unavailable


PART_CHARS = 8192


@dataclass(frozen=True)
class Cell:
    snapshot: object
    statement: object
    parameters: dict
    chars: int
    size_bytes: int
    quoted: bool

    def fragments(self):
        """UTF-8 raw bytes, <=4*PART_CHARS per fragment; no snapshot replacement."""
        source = self.statement.subquery()
        value = cast(next(iter(source.c)), Text)
        received = 0
        self.snapshot.check()
        for offset in range(1, self.chars + 1, PART_CHARS):
            result = self.snapshot._bounded_one(select(func.substr(value, offset, PART_CHARS)), self.parameters)
            fragment = result[0]
            if type(fragment) is not str or len(fragment) != min(PART_CHARS, self.chars - offset + 1):
                raise Unavailable('EXPORT_SNAPSHOT_FRAGMENT_INVALID')
            body = fragment.encode('utf-8')
            received += len(body)
            if received > self.size_bytes:
                raise Unavailable('EXPORT_SNAPSHOT_FRAGMENT_INVALID')
            yield body
        if received != self.size_bytes:
            raise Unavailable('EXPORT_SNAPSHOT_FRAGMENT_INVALID')

    def csv_fragments(self):
        """QUOTE_MINIMAL cell matching legacy csv.writer(lineterminator='\\n').

        Intended for multi-column rows (all five detailed CSV contracts).
        Delimiters/newline are the row provider's responsibility. Empty cells
        remain empty. CR alone is not quoted by Python with that terminator.
        """
        self.snapshot.check()
        if self.quoted:
            yield b'"'
        for body in self.fragments():
            yield body.replace(b'"', b'""') if self.quoted else body
        if self.quoted:
            yield b'"'


def prepare(snapshot, statement, parameters=None):
    """Prepare a stable, single-row/single-column SELECT, using scalar metadata.

    Caller supplies an indexed unique identity and the exact legacy textual
    expression. The SELECT must not contain a business-sized LIMIT/OFFSET
    cursor: it identifies one immutable row within this attempt's snapshot.
    """
    if not isinstance(statement, Select) or len(statement.selected_columns) != 1:
        raise Unavailable('EXPORT_SNAPSHOT_CELL_SELECT_REQUIRED')
    parameters = dict(parameters or {})
    source = statement.subquery()
    value = func.coalesce(cast(next(iter(source.c)), Text), literal(''))
    quoted = or_(func.strpos(value, ',') > 0,
        func.strpos(value, '"') > 0, func.strpos(value, '\n') > 0)
    row = snapshot._bounded_one(select(func.char_length(value), func.octet_length(value), quoted), parameters)
    if (type(row[0]) is not int or row[0] < 0 or type(row[1]) is not int
            or row[1] < row[0] or type(row[2]) is not bool):
        raise Unavailable('EXPORT_SNAPSHOT_CELL_INVALID')
    return Cell(snapshot, statement, parameters, row[0], row[1], row[2])
