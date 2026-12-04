"""Bounded private reads of a fully published immutable recovery index.

Positions here are internal, NOT HTTP cursors or authorization. Callers must
finish the view before publishing its result. No reader repairs, queues work,
loads original Texts, or decodes an unbounded JSON value/container.
"""

from collections import OrderedDict
import json

from sqlalchemy import func, select

from app import console_archive_index as index, console_recovery_fragments as source

MAX_PAGE = 50
MAX_RAW = source.PART_CHARS
PART_CACHE = 4


class ValueTooLarge(ValueError):
    """Use bounded raw pages/metadata, never truncate a value into a fake one."""


def decode_node(row, document):
    """Pure strict index validation shared by reads and generation proofs.

    This validates metadata only, not publication/authorization. HTTP callers
    still require View's coverage, immutable bundle and final fences.
    """
    from app import console_read_models as rm
    try:
        if (row is None or type(row['node_id']) is not int or not 0 < row['node_id'] < 2**63
                or row['kind'] not in {'object', 'array', 'string', 'number', 'boolean', 'null'}
                or any(type(row[key]) is not int for key in ('start', 'end'))
                or not 0 <= row['start'] < row['end'] <= document['chars']
                or (row['parent_id'] is None) != (row['node_id'] == 1)
                or row['node_id'] == 1 and (row['key_json'] is not None or row['member_index'] is not None)
                or row['node_id'] != 1 and (row['key_json'] is None) == (row['member_index'] is None)
                or row['parent_id'] is not None and (type(row['parent_id']) is not int or not 0 < row['parent_id'] < row['node_id'])
                or row['member_index'] is not None and (type(row['member_index']) is not int or row['member_index'] < 0)):
            raise ValueError('Invalid archived node')
        if row['kind'] in {'object', 'array'}:
            if type(row['items']) is not int or row['items'] < 0 or row['chars'] is not None:
                raise ValueError('Invalid container cardinality')
        elif row['kind'] == 'string':
            if type(row['chars']) is not int or row['chars'] < 0 or row['items'] is not None:
                raise ValueError('Invalid archived string length')
        elif row['items'] is not None or row['chars'] is not None:
            raise ValueError('Invalid scalar metadata')
        key = row['key_json']
        if key is not None and (not isinstance(key, str) or len(key) > 1538
                or not isinstance(json.loads(key), str) or len(json.loads(key)) > 128):
            raise ValueError('Invalid archived member name')
    except (ValueError, TypeError, KeyError, RecursionError) as error:
        raise rm.ArchivePending('Índice histórico indisponível; evidência original preservada.') from error
    return dict(row)


class View:
    def __init__(self, connection, current, wave):
        from app import console_read_models as rm, console_read_panels as panels
        if type(wave) is not int or not 0 < wave < 2**63:
            raise ValueError('Invalid archived wave')
        if (current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']
                or not rm.facts.ready(connection,current['tenant_id'])):
            raise rm.ArchivePending('Histórico aguardando baseline/fatos aplicados compatíveis.')
        self.connection, self.current, self.wave = connection, current, wave
        self._parts = OrderedDict()
        row = connection.execute(select(*(func.substr(column, 1, 4097).label(column.name)
            if column.name == 'bundle_json' else column for column in index.heads.c)).where(
                index.heads.c.tenant_id == current['tenant_id'], index.heads.c.wave_id == wave)).mappings().first()
        private = panels.current_connection(connection)
        ceiling = int(current['version'])+int(private is not None and private.connection is connection)
        try:
            if (row is None or row['protocol'] != index.VERSION or row['generation'] != current['generation']
                    or not 0 < row['source_version'] <= ceiling or rm.facts.timestamp(row['computed_at']) is None):
                raise ValueError('Unpublished recovery index')
            self.bundle = index._small(row['bundle_json'])
            if index._bundle(connection, current, wave) != self.bundle:
                raise ValueError('Recovery input changed')
        except (rm.ProjectionUnavailable, ValueError, TypeError, KeyError, RecursionError) as error:
            raise rm.ArchivePending('Histórico de recuperação aguardando consolidação íntegra.') from error
        self.publication = dict(row)

    def __enter__(self):
        return self

    def __exit__(self, error_type, _error, _traceback):
        if error_type is None:
            self.finish()

    def document(self, field):
        if field not in source.FIELDS:
            raise ValueError('Unknown recovery field')
        return self.bundle['fields'][field]

    def _node(self, row, field):
        from app import console_read_models as rm
        try:
            document = self.document(field)
        except (ValueError, TypeError, KeyError, RecursionError) as error:
            raise rm.ArchivePending('Índice histórico indisponível; evidência original preservada.') from error
        return decode_node(row, document)

    def node(self, field, identity=1):
        if field == 'manifest_csv' or type(identity) is not int or not 0 < identity < 2**63:
            raise ValueError('Invalid indexed recovery node')
        row = self.connection.execute(select(index.nodes).where(
            index.nodes.c.tenant_id == self.current['tenant_id'],
            index.nodes.c.artifact_id == self.document(field)['artifact_id'], index.nodes.c.node_id == identity)).mappings().first()
        return self._node(row, field)

    def field(self, field, parent, name):
        if not isinstance(name, str) or len(name) > 128:
            raise ValueError('Invalid recovery member name')
        parent = self.node(field, parent)
        if parent['kind'] != 'object':
            raise ValueError('Recovery member lookup requires an object')
        # Last occurrence matches json.loads, while the child page retains all
        # occurrences so duplicate members never disappear from the evidence.
        row = self.connection.execute(select(index.nodes).where(
            index.nodes.c.tenant_id == self.current['tenant_id'],
            index.nodes.c.artifact_id == self.document(field)['artifact_id'],
            index.nodes.c.parent_id == parent['node_id'],
            index.nodes.c.key_json == json.dumps(name, ensure_ascii=True)).order_by(index.nodes.c.node_id.desc()).limit(1)).mappings().first()
        return self._node(row, field) if row is not None else None

    def children(self, field, parent=1, *, after=None, seen=None, limit=20):
        from app import console_read_models as rm
        if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
            raise ValueError('Invalid recovery page limit')
        parent = self.node(field, parent)
        if parent['kind'] not in {'array', 'object'}:
            raise ValueError('Recovery child page requires a container')
        array = parent['kind'] == 'array'
        position = -1 if array else 0
        if after is not None:
            if type(after) is not int or not position <= after < 2**63:
                raise ValueError('Invalid recovery child position')
            position = after
        if seen is None:
            if not array and position:
                raise ValueError('Object continuation requires its previous child count')
            seen = position+1 if array else 0
        if type(seen) is not int or not 0 <= seen <= parent['items'] or array and seen != position+1:
            raise ValueError('Invalid recovery child coverage')
        table = index.nodes
        base = select(table).where(table.c.tenant_id == self.current['tenant_id'],
            table.c.artifact_id == self.document(field)['artifact_id'], table.c.parent_id == parent['node_id'])
        query = (base.where(table.c.member_index > position).order_by(table.c.member_index, table.c.node_id)
            if array else base.where(table.c.member_index.is_(None), table.c.node_id > position)
                .order_by(table.c.member_index,table.c.node_id))
        rows = list(self.connection.execute(query.limit(limit+1)).mappings())
        items = [self._node(row, field) for row in rows[:limit]]
        if ((len(rows) <= limit) != (seen+len(items) == parent['items'])
                or seen+len(items) > parent['items']
                or any(not parent['start'] < item['start'] < item['end'] < parent['end'] for item in items)
                or array and any(item['member_index'] != seen+ordinal or item['key_json'] is not None
                    for ordinal, item in enumerate(items))
                or not array and any(item['key_json'] is None for item in items)):
            raise rm.ArchivePending('Página histórica sem cobertura íntegra; nenhuma linha foi inventada.')
        next_position = items[-1]['member_index' if array else 'node_id'] if len(rows) > limit else None
        return dict(items=items, next=next_position, seen=seen+len(items), total=parent['items'])

    def raw(self, field, start=0, *, limit=MAX_RAW):
        doc = self.document(field)
        if (type(start) is not int or not 0 <= start <= doc['chars']
                or type(limit) is not int or not 1 <= limit <= MAX_RAW):
            raise ValueError('Invalid bounded recovery text range')
        end = min(start+limit, doc['chars'])
        result = []
        for ordinal in range(start//source.PART_CHARS, (end-1)//source.PART_CHARS+1) if end > start else ():
            cache_key = (doc['artifact_id'], ordinal)
            if cache_key not in self._parts:
                self._parts[cache_key] = source.part(self.connection, doc, ordinal)[0]
                if len(self._parts) > PART_CACHE:
                    self._parts.popitem(last=False)
            self._parts.move_to_end(cache_key)
            body = self._parts[cache_key]
            origin = ordinal*source.PART_CHARS
            result.append(body[max(0, start-origin):min(len(body), end-origin)])
        return ''.join(result)

    def scalar(self, field, identity):
        from app import console_read_models as rm
        node = self.node(field, identity)
        if node['kind'] in {'object', 'array'}:
            raise ValueError('Containers must be paged, not materialized')
        length = node['end']-node['start']
        if length > MAX_RAW:
            raise ValueTooLarge('Archived scalar requires bounded text pages')
        try:
            value=json.loads(self.raw(field, node['start'], limit=length))
            valid = (isinstance(value,str) and len(value)==node['chars'] if node['kind']=='string' else
                type(value)in(int,float) if node['kind']=='number' else
                type(value)is bool if node['kind']=='boolean' else value is None)
            if not valid:raise ValueError('Scalar type/length differs from its index')
            return value
        except (ValueError, TypeError, RecursionError) as error:
            raise rm.ArchivePending('Valor histórico incompatível com seu índice.') from error

    def text(self, field, identity, *, after=None, limit=MAX_RAW):
        """Decode a bounded string page without splitting escapes/surrogate pairs.

        ``after`` is an INTERNAL (raw offset, decoded count) continuation. A
        future HTTP caller must sign/bind it to this publication and node.
        """
        from app import console_read_models as rm
        if type(limit) is not int or not 12 <= limit <= MAX_RAW:
            raise ValueError('Invalid archived string page limit')
        node=self.node(field,identity)
        if node['kind']!='string':raise ValueError('String paging requires a string node')
        size=node['end']-node['start']-2
        offset,seen=0,0
        if after is not None:
            if (not isinstance(after,(tuple,list)) or len(after)!=2
                    or any(type(value)is not int for value in after)
                    or not 0<=after[0]<=size or not 0<=after[1]<=node['chars']):
                raise ValueError('Invalid archived string continuation')
            offset,seen=after
        if (self.raw(field,node['start'],limit=1)!='"'
                or self.raw(field,node['end']-1,limit=1)!='"'):
            raise rm.ArchivePending('Delimitadores de texto histórico incompatíveis.')
        raw=self.raw(field,node['start']+1+offset,limit=min(limit,size-offset))if offset<size else ''
        final=offset+len(raw)==size
        cursor=0
        try:
            while cursor<len(raw):
                if raw[cursor]!='\\':
                    cursor+=1
                    continue
                if cursor+1>=len(raw):break
                escape=raw[cursor+1]
                if escape!='u':
                    if escape not in '"\\/bfnrt':raise ValueError('Invalid string escape')
                    cursor+=2
                    continue
                if cursor+6>len(raw):break
                code=int(raw[cursor+2:cursor+6],16)
                if 0xd800<=code<=0xdbff:
                    # A high surrogate at a page edge must be reconsidered
                    # together with the next token, never decoded separately.
                    if not final and cursor+12>len(raw):break
                    if cursor+12<=len(raw)and raw[cursor+6:cursor+8]=='\\u':
                        low=int(raw[cursor+8:cursor+12],16)
                        if 0xdc00<=low<=0xdfff:
                            cursor+=12
                            continue
                cursor+=6
            if cursor==0 and raw:raise ValueError('String page made no progress')
            value=json.loads('"'+raw[:cursor]+'"')
            complete=offset+cursor==size
            if (complete and seen+len(value)!=node['chars']
                    or not complete and seen+len(value)>=node['chars']):
                raise ValueError('String coverage differs from its index')
        except (ValueError, TypeError, RecursionError) as error:
            raise rm.ArchivePending('Página de texto histórico sem cobertura íntegra.') from error
        return dict(text=value,total_chars=node['chars'],read_chars=seen+len(value),
            next=None if complete else [offset+cursor,seen+len(value)])

    def summary(self):
        from app import console_read_models as rm
        def counter(parent, name, *, required=False):
            node = self.field('report_json', parent, name)
            if node is None and not required:
                return 0  # Existing legacy DTO's absent optional counter.
            if node is None or node['kind'] != 'number':
                raise rm.ArchivePending('Contador histórico ausente ou incompatível.')
            value = self.scalar('report_json', node['node_id'])
            if type(value) is not int or value < 0:
                raise rm.ArchivePending('Contador histórico inválido.')
            return value
        summary = self.field('report_json', 1, 'summary')
        if summary is not None and summary['kind'] != 'object':
            raise rm.ArchivePending('Resumo histórico incompatível.')
        return dict(objects=counter(1, 'objects', required=True), bytes=counter(1, 'bytes', required=True),
            summary={name: counter(summary['node_id'], name) if summary else 0
                for name in ('transferred_files', 'transferred_bytes')})

    def finish(self):
        """Revalidate after all bounded reads; discard a mixed result."""
        from app import console_read_models as rm
        latest = rm.state(self.connection)
        row = self.connection.execute(select(index.heads.c.generation, index.heads.c.source_version,
            index.heads.c.protocol, func.substr(index.heads.c.bundle_json, 1, 4097).label('bundle_json')).where(
                index.heads.c.tenant_id == self.current['tenant_id'], index.heads.c.wave_id == self.wave)).mappings().first()
        try:
            if (latest['tenant_id'] != self.current['tenant_id'] or latest['generation'] != self.current['generation']
                    or latest['state']!='SHADOW' or not latest['capture_enabled'] or not latest['baseline_complete']
                    or not rm.facts.ready(self.connection,latest['tenant_id'])
                    or row is None or any(row[key] != self.publication[key] for key in row)
                    or index._bundle(self.connection, self.current, self.wave) != self.bundle):
                raise ValueError('Recovery publication changed')
        except (rm.ProjectionUnavailable, ValueError, TypeError, KeyError) as error:
            raise rm.ArchivePending('Histórico mudou durante a leitura; aguarde a consolidação.') from error
