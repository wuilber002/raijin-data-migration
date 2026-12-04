"""Complete canonical error JSON, authorized by its immutable report parent."""

from dataclasses import dataclass
import hashlib

from sqlalchemy import select

from app import console_failure_artifacts as source, console_failure_pages as pages
from app.console_archive_files import bound


@dataclass(frozen=True)
class File:
    wave: int
    identity: int
    generation: str
    source_version: int
    document: dict

    @property
    def media_type(self):
        return 'application/json'

    @property
    def headers(self):
        doc = self.document
        return {'Content-Disposition': f'attachment; filename="wave-{self.wave}-failure-{self.identity}.json"',
            'Content-Length': str(doc['chars']), 'Cache-Control': 'private, no-store', 'Accept-Ranges': 'none',
            'X-Content-Type-Options': 'nosniff', 'ETag': f'"failure-{doc["artifact_id"]}-{doc["signature"]}"',
            'X-Raijin-Failure-Generation': self.generation, 'X-Raijin-Failure-Version': str(self.source_version),
            'X-Raijin-Artifact-Chain-SHA256': doc['checksum'], 'X-Raijin-Artifact-SHA256': doc['signature']}

    def chunks(self, engine):
        from app import console_read_models as rm
        doc, total, checksum = self.document, 0, source.INITIAL_CHAIN
        signature = hashlib.sha256()
        for ordinal in range(doc['parts']):
            with engine.connect() as connection:
                bound(connection)
                body, digest = source.part(connection, doc, ordinal)
            # Canonical JSON is ASCII: byte length is exactly character length.
            value = body.encode('ascii')
            total += len(value)
            checksum = source.chain(checksum, ordinal, body, digest)
            signature.update(value)
            if total > doc['chars'] or ordinal == doc['parts']-1 and (
                    total != doc['chars'] or checksum != doc['checksum'] or signature.hexdigest() != doc['signature']):
                raise rm.ProjectionUnavailable('Integridade da evidência incompatível; download interrompido.')
            # No transaction/connection survives a yield or client backpressure.
            yield value
        if not doc['parts']:
            raise rm.ProjectionUnavailable('Evidência canônica vazia/incompatível; download interrompido.')


def prepare(connection, current, wave, cursor):
    """Only metadata before headers; HTTP still must authorize the report/user."""
    from app import console_read_models as rm
    signing_key = pages.key(connection)
    value = pages.resume(cursor, signing_key)
    if value['kind'] != 'file':
        raise ValueError('Not a complete failure file reference')
    pages.prove(connection, current, wave, value)
    identity, artifact, signature = value['position']
    table = rm.failure_groups.groups
    group = connection.execute(select(table.c.first_id, table.c.artifact_id).where(table.c.tenant_id == current['tenant_id'],
        table.c.generation == value['frame'], table.c.signature == signature)).first()
    if group is None or group.first_id != identity or group.artifact_id != artifact:
        raise rm.ProjectionUnavailable('Evidência não pertence ao grupo/relatório publicado.')
    document = source.pinned_document(connection, artifact, identity, signature, wave_id=wave, source_id=value['source'])
    resource = File(wave=wave, identity=identity, generation=value['frame'], source_version=value['version'], document=document)
    pages.prove(connection, rm.state(connection), wave, value)
    if pages.key(connection) != signing_key:
        raise pages.PageChanged('A assinatura mudou; reabra o relatório.')
    return resource
