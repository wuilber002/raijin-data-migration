"""One bounded catalog observation per Root turn; no cross-turn cache."""
from sqlalchemy import BigInteger, DateTime, Integer, String, bindparam, inspect, text

from app import console_source_raw_epochs as raw


def _shape(connection, table, columns, primary, indexes, error):
    actual = {column['name']: column for column in columns}
    if (set(actual) != set(table.c.keys())
            or primary.get('constrained_columns')
            != [column.name for column in table.primary_key]):
        raise raw.Unavailable(error)
    for column in table.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if (isinstance(column.type, DateTime)
                and connection.dialect.name == 'postgresql'):
            compatible = compatible and field['type'].timezone
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable(error)
    indices = {index['name']: index['column_names']
               for index in indexes}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in table.indexes):
        raise raw.Unavailable(error)


def check(connection, *groups, mandatory=False):
    catalog = inspect(connection)
    enabled = []
    selected = []
    grouped = [(metadata.sorted_tables, error) for metadata, error in groups]
    exists = catalog.has_table
    if connection.dialect.name == 'postgresql' and grouped:
        # Match unqualified relation visibility. Include views so that a
        # shadowing view fails shape validation instead of disabling a group.
        names = [table.name for tables, _ in grouped for table in tables]
        visible = set(connection.scalars(text("""
            SELECT c.relname FROM pg_catalog.pg_class AS c
            JOIN pg_catalog.pg_namespace AS ns ON ns.oid = c.relnamespace
            WHERE c.relname IN :names AND c.relkind IN ('r','p','f','v','m')
              AND ns.nspname <> 'pg_catalog'
              AND pg_catalog.pg_table_is_visible(c.oid)
        """).bindparams(bindparam('names', expanding=True)), {'names': names}))
        exists = visible.__contains__
    for tables, error in grouped:
        present = [exists(table.name) for table in tables]
        if not any(present) and not mandatory:
            enabled.append(False)
            continue
        if not all(present):
            raise raw.Unavailable(error)
        enabled.append(True)
        selected.extend((table, error) for table in tables)
    if selected:
        names = [table.name for table, _ in selected]
        columns = catalog.get_multi_columns(filter_names=names)
        primary = catalog.get_multi_pk_constraint(filter_names=names)
        indexes = catalog.get_multi_indexes(filter_names=names)
        for table, error in selected:
            key = (None, table.name)
            _shape(connection, table, columns.get(key, ()), primary.get(key, {}),
                   indexes.get(key, ()), error)
    return tuple(enabled)
