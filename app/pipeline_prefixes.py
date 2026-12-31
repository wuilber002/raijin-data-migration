"""Continuous pipelines: literal S3 keys, validated against the local discovery."""
import hashlib
import json
import re
from dataclasses import dataclass, replace
from urllib.parse import unquote

from fastapi import HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, case, func, or_, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.functions import FunctionElement

MAX_PREFIXES = 2000
MARKER = 'raijin:prefix-list:v1:'
EXT_MARKER = 'raijin:extensions:v1:'


@dataclass(frozen=True)
class Extensions:
    prefixes: tuple
    patterns: tuple
    sensitive: bool
    ordered: bool

    def rank(self, column):
        key = column if self.sensitive else func.lower(column)
        return case(*[(func.substr(key, func.length(key) - len(suffix) + 1) == suffix, index)
                      for index, suffix in enumerate(self.patterns)])

    def first_group(self, session, run, pending=False):
        """Keep a partially reserved P0 page in its original group after restart."""
        from app import main as m
        if not self.ordered:
            return self
        obj, item = m.ObjectRecord, m.ImportPipelineItem
        if pending:
            rank = session.scalar(select(self.rank(obj.object_key)).join_from(item, obj, obj.id == item.object_id)
                .where(item.pipeline_run_id == run.id, item.wave_id.is_(None)).limit(1))
            if rank is None:
                raise ValueError('Reserved object outside extension scope')
        else:
            filters = m.discovered_object_filters(run.source_id, list(self.prefixes) or '', run.selection_storage_class)
            # Stop at the first nonempty group; avoid sorting the inventory.
            rank = next((i for i, suffix in enumerate(self.patterns) if session.scalar(
                select(obj.id).where(*filters, obj.wave_id.is_(None),
                    predicate(obj.object_key, replace(self, patterns=(suffix,), prefixes=()))).limit(1))
                is not None), None)
        return replace(self, patterns=(self.patterns[rank],)) if rank is not None else self


def suffixes(values, sensitive):
    if not values or len(values) > 64:
        raise ValueError('Expected 1–64 extensions')
    result = []
    for pattern in values:
        if len(pattern) > 100 or not re.fullmatch(r'\*\.[A-Za-z0-9_+-]+(?:\.[A-Za-z0-9_+-]+)*', pattern):
            raise ValueError('Expected *.bam or *.vcf.gz')
        suffix = pattern[1:] if sensitive else pattern[1:].lower()
        if suffix in result:
            raise ValueError('Duplicate extension')
        result.append(suffix)
    return tuple(result)


def extension_marker(uris, patterns, sensitive, ordered):
    return EXT_MARKER + hashlib.sha256(json.dumps([uris, patterns, sensitive, ordered]).encode()).hexdigest()


def run_marker(payload):
    if payload.extensions:
        return extension_marker(payload.prefixes, payload.extensions, payload.case_sensitive, payload.extension_priority)
    return marker(payload.prefixes) if payload.prefixes else payload.prefix.strip()


class PrefixRequest(BaseModel):
    content: str = Field(max_length=8_388_608)
    existing: list[str] = Field(default_factory=list, max_length=MAX_PREFIXES)


class PrefixError(ValueError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def parse(uri, bucket):
    path = uri.removeprefix('s3://')
    name, _, encoded = path.partition('/')
    if not uri.startswith('s3://') or not name or not encoded:
        raise PrefixError('INVALID_URI', 'Use s3://bucket/prefixo.')
    if name != bucket:
        raise PrefixError('WRONG_BUCKET', 'Bucket diferente da source.')
    if re.search(r'%(?![\da-fA-F]{2})', encoded):
        raise PrefixError('INVALID_ENCODING', 'Codificação inválida na URI.')
    try:
        key = unquote(encoded, errors='strict')
    except UnicodeError:
        raise PrefixError('INVALID_UTF8', 'Codificação UTF-8 inválida.') from None
    if len(key.encode()) > 1024 or any(ord(c) < 32 for c in key):
        raise PrefixError('INVALID_PREFIX', 'Prefixo inválido ou maior que 1024 bytes.')
    return key


class PrefixMatch(FunctionElement):
    """One bound list, including for inventories with thousands of prefixes."""
    type = Boolean()
    inherit_cache = True


@compiles(PrefixMatch, 'postgresql')
def _pg_match(element, compiler, **kw):
    column, data = element.clauses
    return '(%s ^@ ANY (ARRAY(SELECT json_array_elements_text(CAST(%s AS json)))))' % (
        compiler.process(column, **kw), compiler.process(data, **kw))


@compiles(PrefixMatch, 'sqlite')
def _sqlite_match(element, compiler, **kw):
    column, data = element.clauses
    return ('EXISTS (SELECT 1 FROM json_each(%s) AS prefix_list '
            'WHERE substr(%s, 1, length(prefix_list.value)) = prefix_list.value)') % (
        compiler.process(data, **kw), compiler.process(column, **kw))


def predicate(column, keys):
    if isinstance(keys, Extensions):
        key = column if keys.sensitive else func.lower(column)
        groups = {}
        for suffix in keys.patterns:
            groups.setdefault(len(suffix), []).append(suffix)
        matched = or_(*(func.substr(key, func.length(key) - width + 1).in_(suffixes)
                        for width, suffixes in groups.items()))
        return matched & predicate(column, keys.prefixes) if keys.prefixes else matched
    if not keys or not all(keys):
        raise ValueError('Empty prefix filter')
    return PrefixMatch(column, json.dumps(keys))


def match(column, key, dialect):
    if dialect == 'postgresql':
        return column.startswith(key, autoescape=True)
    return func.substr(column, 1, len(key)) == key


def validate(session, source, request):
    from app import main as m
    lines = [(i, s.strip()) for i, s in enumerate(request.content.lstrip('\ufeff').splitlines(), 1)
             if s.strip() and not s.strip().startswith('#')]
    if not lines or len(lines)+len(request.existing) > MAX_PREFIXES:
        raise HTTPException(422, f'Informe prefixos. Limite de {MAX_PREFIXES} por configuração.',
                            headers={'X-Raijin-Error-Code': 'PREFIX_COUNT_INVALID'})
    errors, entries = {}, []
    scope = tuple(m.source_prefix_values(source))
    for i, uri in [(0, u) for u in request.existing]+lines:
        try:
            key = parse(uri, source.s3_bucket)
            if not key.startswith(scope):
                raise PrefixError('OUT_OF_SCOPE', 'Fora do escopo da source.')
            entries.append((key, i, uri))
        except PrefixError as exc:
            if not i:
                raise HTTPException(422, str(exc), headers={'X-Raijin-Error-Code': 'PREFIX_' + exc.code}) from exc
            errors[i] = dict(code=exc.code, reason=str(exc))
    # In lexical order all descendants immediately follow their ancestor.
    root = None
    for entry in sorted(entries):
        key, i, uri = entry
        if root and key.startswith(root[0]):
            for item, other in ((entry, root), (root, entry)):
                if item[1]:
                    reason = 'Duplicado' if key == root[0] else 'Sobreposição'
                    where = f'linha {other[1]}' if other[1] else 'lista atual'
                    errors.setdefault(item[1], dict(
                        code='DUPLICATE' if key == root[0] else 'OVERLAP',
                        reason=f'{reason}: {other[2]} ({where}).',
                        conflicting_uri=other[2], conflicting_line=other[1]))
        else:
            root = entry
    obj = m.ObjectRecord
    dialect = session.get_bind().dialect.name
    checks = [(i, select(obj.id).where(obj.source_id == source.id, obj.is_current_revision.is_(True),
               match(obj.object_key, key, dialect)).exists()) for key, i, _ in entries if i and i not in errors]
    for start in range(0, len(checks), 64):
        batch = checks[start:start+64]
        found = session.execute(select(*(expr for _, expr in batch))).one()
        for (i, _), exists in zip(batch, found):
            if not exists:
                errors[i] = dict(code='NOT_FOUND', reason='Não encontrado no discovery da source.')
    return dict(total=len(lines), accepted=[] if errors else [uri for _, uri in lines],
                rejected=[dict(line=i, uri=uri, **errors[i]) for i, uri in lines if i in errors])


def suggestions(session, source, query):
    from app import main as m
    key = parse(query, source.s3_bucket) if query.startswith('s3://') else query
    if not key or '\x00' in key:
        return []
    obj = m.ObjectRecord
    # Seek past the last directory instead of reading all its object rows.
    result = []
    scope = tuple(m.source_prefix_values(source))
    dialect = session.get_bind().dialect.name
    stmt = select(obj.object_key).where(obj.source_id == source.id, obj.is_current_revision.is_(True),
        match(obj.object_key, key, dialect)).order_by(obj.object_key).limit(1)
    skip = None
    for _ in range(15):
        item = session.scalar(stmt if skip is None else stmt.where(skip))
        if not item:
            break
        slash = item.find('/', len(key))
        prefix = item if slash < 0 else item[:slash+1]
        if prefix.startswith(scope):
            result.append(prefix)
        if slash >= 0 and dialect == 'sqlite':
            skip = obj.object_key >= prefix[:-1]+'0'
        else:
            skip = obj.object_key > prefix
            if slash >= 0:
                stmt = stmt.where(~match(obj.object_key, prefix, dialect))
    return result


def validated(session, source, payload):
    keys = validated_prefixes(session, source, payload)
    if getattr(payload, 'extensions', None):
        return Extensions(tuple(keys), suffixes(payload.extensions, payload.case_sensitive),
                          payload.case_sensitive, payload.extension_priority)
    return keys


def validated_prefixes(session, source, payload):
    if payload.prefixes is None:
        return payload.prefix
    if payload.prefix or any(len(u) > 3200 or not u.startswith('s3://') or
                             u.splitlines() != [u] or u.strip() != u for u in payload.prefixes):
        raise HTTPException(422, 'Lista de prefixos inválida.')
    report = validate(session, source, PrefixRequest(content='\n'.join(payload.prefixes)))
    if report['rejected']:
        raise HTTPException(422, 'Revise os prefixos: '+report['rejected'][0]['reason'])
    return [parse(uri, source.s3_bucket) for uri in payload.prefixes]


def marker(uris):
    return MARKER + hashlib.sha256(json.dumps(uris).encode()).hexdigest()


def selection(session, run):
    from app import wave_configurations
    value = run.selection_prefix or ''
    if value.startswith(EXT_MARKER):
        config = wave_configurations.configuration_for_run(session, run)
        params = json.loads(config.parameters_json) if config else {}
        uris, patterns = params.get('prefixes'), params.get('extensions')
        sensitive, ordered = params.get('case_sensitive'), params.get('extension_priority')
        if not config or config.source_id != run.source_id or extension_marker(
                uris, patterns, sensitive, ordered) != value:
            raise ValueError('Extension scope changed')
        return Extensions(tuple(parse(uri, run.source.s3_bucket) for uri in uris or []),
                          suffixes(patterns, sensitive), sensitive, ordered)
    if not value.startswith(MARKER) or len(value) != len(MARKER)+64:
        return value
    config = wave_configurations.configuration_for_run(session, run)
    params = json.loads(config.parameters_json) if config else {}
    uris = params.get('prefixes')
    if not uris or config.source_id != run.source_id or marker(uris) != value:
        raise ValueError('Lista de prefixos ausente ou alterada.')
    return [parse(uri, run.source.s3_bucket) for uri in uris]
