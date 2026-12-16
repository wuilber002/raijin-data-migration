"""Versioned route observations; no scheduler or AWS operations run on import."""
import hashlib
import json
from datetime import datetime, timezone
import socket
import ssl
from urllib.parse import urlparse

from sqlalchemy import Column, DateTime, Integer, MetaData, String, Table, Text, inspect

metadata = MetaData()
observations = Table('aws_route_health_observations', metadata,
    Column('region_id', Integer, primary_key=True),
    Column('service', String(16), primary_key=True),
    Column('check_kind', String(24), primary_key=True),
    Column('fingerprint', String(64), nullable=False),
    Column('status', String(24), nullable=False),
    Column('observed_at', DateTime(timezone=True), nullable=False),
    Column('expires_at', DateTime(timezone=True), nullable=False),
    Column('reason', String(80), nullable=True),
    Column('message', Text, nullable=True))


def fingerprint(region, service):
    """Changing any route-relevant configuration invalidates old evidence."""
    if service not in {'S3', 'STS'}:
        raise ValueError('Invalid service')
    fields=('id','aws_connection_id','aws_region','active','sts_endpoint_url',
            's3_endpoint_url','s3_addressing_style','tls_ca_bundle_path')
    values={name:getattr(region,name) for name in fields}
    values['service']=service
    data=json.dumps(values,sort_keys=True,separators=(',',':'),ensure_ascii=True)
    return hashlib.sha256(data.encode('utf-8')).hexdigest()


def effective_status(row, expected_fingerprint, now=None):
    """Old or differently configured observations never block a route."""
    if row is None or row['fingerprint'] != expected_fingerprint:
        return 'UNKNOWN'
    now=now or datetime.now(timezone.utc)
    expires=row['expires_at']
    if expires.tzinfo is None:
        expires=expires.replace(tzinfo=timezone.utc)
    if expires <= now or row['status'] not in {'AVAILABLE','UNAVAILABLE'}:
        return 'UNKNOWN'
    return row['status']


def install(connection):
    metadata.create_all(connection)


def preflight(connection, *, mandatory=False):
    catalog=inspect(connection)
    if not catalog.has_table(observations.name):
        if mandatory:
            raise ValueError('Route health schema missing')
        return False
    columns={item['name']:item for item in catalog.get_columns(observations.name)}
    if set(columns)!=set(observations.c.keys()):
        raise ValueError('Route health columns incompatible')
    for expected in observations.c:
        actual=columns[expected.name]
        if not isinstance(actual['type'],type(expected.type)):
            raise ValueError('Route health column type incompatible')
        if isinstance(expected.type,String) and actual['type'].length!=expected.type.length:
            raise ValueError('Route health column length incompatible')
        if isinstance(expected.type,DateTime) and connection.dialect.name=='postgresql' and not actual['type'].timezone:
            raise ValueError('Route health timestamp timezone incompatible')
        if actual.get('nullable') != expected.nullable:
            raise ValueError('Route health nullability incompatible')
    primary=catalog.get_pk_constraint(observations.name).get('constrained_columns') or []
    if primary!=['region_id','service','check_kind']:
        raise ValueError('Route health key incompatible')
    return True


def check_tls(region_name, endpoint_url, ca_bundle, service):
    """Check TCP and TLS only; this is not an AWS permission test."""
    if service not in {'S3','STS'}:
        raise ValueError('Invalid service')
    if endpoint_url:
        endpoint=urlparse(endpoint_url)
        if endpoint.scheme!='https' or not endpoint.hostname or endpoint.username or endpoint.password:
            raise ValueError('Invalid HTTPS endpoint')
        host,port=endpoint.hostname,endpoint.port or 443
    else:
        from botocore.session import get_session
        resolved=get_session().get_component('endpoint_resolver').construct_endpoint(service.lower(),region_name)
        if not resolved or not resolved.get('hostname'):
            raise ValueError('Unknown AWS regional endpoint')
        host,port=resolved['hostname'],443
    context=ssl.create_default_context(cafile=ca_bundle or None)
    try:
        with socket.create_connection((host,port),timeout=5) as connection:
            with context.wrap_socket(connection,server_hostname=host):
                pass
        return {'status':'AVAILABLE','reason':None}
    except (OSError,ssl.SSLError) as error:
        # No exception message: it may contain endpoint or filesystem details.
        return {'status':'UNAVAILABLE','reason':type(error).__name__[:80]}
