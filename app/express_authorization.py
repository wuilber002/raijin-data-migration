"""Read-only historical preparation schema for upgrades and diagnostics."""
from sqlalchemy import BigInteger, CheckConstraint, Column, DateTime, Integer, MetaData, String, Table, Text

grants = Table('express_preparation_control', MetaData(),
    Column('id', Integer, primary_key=True, autoincrement=False),
    Column('revision', BigInteger, nullable=False),
    Column('source_id', BigInteger, nullable=False),
    Column('build', String(40), nullable=False),
    Column('fingerprint', String(64), nullable=False),
    Column('proposal', Text),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    CheckConstraint('id = 1 AND revision > 0'))

def active_scope(session, *, lock=False):
    """Retired. Historical records never confer preparation authority."""
    return None
