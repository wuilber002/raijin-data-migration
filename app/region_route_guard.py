"""Fail-closed comparison of frozen source endpoints and regional profile."""
import json

from sqlalchemy import Boolean
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.functions import FunctionElement

FIELDS = ('sts_endpoint_url', 's3_endpoint_url', 's3control_endpoint_url',
          's3_addressing_style', 'tls_ca_bundle_path')


def snapshot_matches_profile(snapshot, profile):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError('Chave JSON duplicada')
            result[key] = value
        return result
    def invalid_constant(_value):
        raise ValueError('Constante JSON inválida')
    try:
        values = json.loads(snapshot, object_pairs_hook=unique_object, parse_constant=invalid_constant)
    except (TypeError, ValueError):
        return False
    return (isinstance(values, dict) and set(values) == set(FIELDS) and all(values[field] == getattr(profile, field)
                                             for field in FIELDS))


class route_matches(FunctionElement):
    type = Boolean()
    inherit_cache = True


@compiles(route_matches, 'postgresql')
def _postgres(element, compiler, **kwargs):
    snapshot, *values = [compiler.process(item, **kwargs) for item in element.clauses]
    pairs = ', '.join(f"'{field}', {value}" for field, value in zip(FIELDS, values))
    # PostgreSQL 16 is the production baseline. The guarded cast also keeps
    # malformed legacy JSON from taking down the queue query.
    return (f"(CASE WHEN {snapshot} IS JSON OBJECT WITH UNIQUE KEYS "
            f"THEN CASE WHEN pg_input_is_valid({snapshot}, 'jsonb') "
            f"THEN ({snapshot}::jsonb = jsonb_build_object({pairs})) ELSE false END "
            f"ELSE false END)")


@compiles(route_matches, 'sqlite')
def _sqlite(element, compiler, **kwargs):
    snapshot, *values = [compiler.process(item, **kwargs) for item in element.clauses]
    matches = ' AND '.join(
        f"json_type({snapshot}, '$.{field}') IS NOT NULL AND json_extract({snapshot}, '$.{field}') IS {value}"
        for field, value in zip(FIELDS, values))
    unique = (f"NOT EXISTS (SELECT 1 FROM json_tree({snapshot}) AS route_json "
              f"WHERE typeof(route_json.key) = 'text' GROUP BY route_json.parent, route_json.key HAVING count(*) > 1)")
    count = f"(SELECT count(*) FROM json_each({snapshot})) = {len(FIELDS)}"
    return f"(CASE WHEN json_valid({snapshot}) THEN (json_type({snapshot}) = 'object' AND {unique} AND {count} AND {matches}) ELSE 0 END)"
