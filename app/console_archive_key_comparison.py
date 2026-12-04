"""One bounded archived-index key; never reconstruct an original report.

Immutable canonical documents/fragments are shared, not copied per Root
namespace. Every namespaced structural node must agree, including tails
that the initial report preview never reads. Retirement must settle via
the existing archive fence before cutover; no unilateral row is ignored.
"""

from sqlalchemy import func, select

from app import console_archive_index as index, console_archive_reads as reads
from app import console_recovery_fragments as source


def value(connection, tenant, artifact, identity):
    if not source._hex(artifact) or type(identity) is not int or not 0 < identity < 2**63:
        raise ValueError('Invalid archive comparison key')
    row = connection.execute(select(*(func.substr(column, 1, 1539).label(column.name)
        if column.name == 'key_json' else column for column in index.nodes.c)).where(
            index.nodes.c.tenant_id == tenant, index.nodes.c.artifact_id == artifact,
            index.nodes.c.node_id == identity)).mappings().first()
    if row is None: return None
    document = connection.execute(select(source.documents.c.protocol, source.documents.c.kind,
        source.documents.c.wave_id, source.documents.c.chars).where(source.documents.c.artifact_id == artifact)).mappings().first()
    if (document is None or document['protocol'] != source.VERSION or document['kind'] not in {'report_json', 'objects_json'}
            or type(document['wave_id']) is not int or not 0 < document['wave_id'] < 2**63
            or type(document['chars']) is not int or not 0 < document['chars'] < 2**63):
        raise ValueError('Unknown/incompatible canonical archive document')
    decoded = reads.decode_node(row, document)
    # Only the physical namespace may differ. Artifact, ordering, scalar
    # spans, cardinalities and exact encoded member names are public behavior.
    return {key: item for key, item in decoded.items() if key != 'tenant_id'}
