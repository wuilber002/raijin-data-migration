"""Minimal verified parent pricing inputs, never a settings/provider snapshot.

Parents expose monetary folds, not the wave tariff explanation. Free-form
contractual references and provider URLs/errors are hashed for applied-version
proof, but never retained in this context. The common estimator receives explicit
unused placeholders for those explanation fields, not different money rules.
"""

import json
import math

from sqlalchemy import case, func, select

from app import console_cost_inputs as inputs, cost_estimator as estimator

VERSION = 1
KINDS = ('sources', 'aws_connections', 'runtime_settings', 'cost_pricing', 'global_aws_pricing')
ABSENCE_KINDS = ('runtime_settings', 'cost_pricing', 'global_aws_pricing')
SETTING_FIELDS = inputs.FIELDS['runtime_settings']


def pending(connection, current):
    from app import console_read_models as rm
    return any(connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == owner,
        rm.changes.c.entity_type.in_(ABSENCE_KINDS)).limit(1)).first() is not None
        for owner in rm.capture_namespace.input_tenants(current))


def _small_row(connection, table, condition, fields, *, text_fields=()):
    columns = [table.c.id]
    columns += [case((func.length(table.c[field]) <= 65536, table.c[field]), else_=None).label(field)
        if field in text_fields else table.c[field] for field in fields]
    for field in text_fields:
        columns.append(case((func.length(table.c[field]) > 65536, True), else_=False).label('oversized_'+field))
    row = connection.execute(select(*columns).where(condition).limit(1)).mappings().first()
    if row and any(row['oversized_'+field] for field in text_fields):
        raise ValueError('Oversized financial metadata input')
    return dict(row) if row is not None else None


def create(connection, current, source_id):
    """Admitted writer only; all raw reads are constant-size metadata seeks."""
    from app import main, console_read_models as rm
    from app.console_cost_frames import _owned
    _owned(connection, current, write=True)
    if type(source_id) is not int or source_id <= 0:
        raise ValueError('Invalid financial source context')
    if pending(connection, current):
        raise rm.ProjectionUnavailable('Metadados financeiros aguardando aplicação.')
    for table, column in ((rm.bootstrap, 'enumerated'), (rm.facts.checkpoint, 'done')):
        rows = dict(connection.execute(select(table.c.entity_type, table.c[column]).where(
            table.c.tenant_id == current['tenant_id'], table.c.entity_type.in_(KINDS)).limit(len(KINDS)+1)).all())
        if set(rows) != set(KINDS) or not all(rows.values()):
            raise rm.ProjectionUnavailable('Metadados financeiros aguardando replay.')
    source = _small_row(connection, main.Source.__table__, main.Source.id == source_id,
        ('name', 'aws_connection_id', 'aws_region', 'migration_project_id'))
    if source is None:
        raise rm.ProjectionUnavailable('Origem financeira não está disponível.')
    settings_row = _small_row(connection, main.RuntimeSettings.__table__, main.RuntimeSettings.id == 1, SETTING_FIELDS)
    settings = settings_row or {field:main.RuntimeSettings.__table__.c[field].default.arg for field in SETTING_FIELDS}
    connection_row = None
    pricing_row = None
    if source['aws_connection_id'] is not None:
        connection_row = _small_row(connection, main.AwsConnection.__table__,
            main.AwsConnection.id == source['aws_connection_id'], ('label',))
        if connection_row is None:
            raise rm.ProjectionUnavailable('Conexão financeira não está disponível.')
        pricing_row = _small_row(connection, main.CostPricing.__table__,
            main.CostPricing.aws_connection_id == source['aws_connection_id'], inputs.FIELDS['cost_pricing'],
            text_fields=('reference',))
    public_row = _small_row(connection, main.GlobalAwsPricing.__table__,
        main.GlobalAwsPricing.aws_region == source['aws_region'], inputs.FIELDS['global_aws_pricing'],
        text_fields=('rates_json', 'source_url', 'error'))
    public = public_row or dict(aws_region=source['aws_region'], currency='USD', rates_json='{}',
        source_url=None, fetched_at=None, error=None)
    pricing = pricing_row
    if source['aws_connection_id'] is not None and pricing is None:
        pricing = dict(aws_connection_id=source['aws_connection_id'], updated_at=None,
            **main.CostPricingUpdate().model_dump())
    proof = dict(version=VERSION,
        source=inputs.signature('sources', source), settings=inputs.signature('runtime_settings', settings),
        connection=inputs.signature('aws_connections', connection_row) if connection_row else None,
        pricing=inputs.signature('cost_pricing', pricing) if pricing else None,
        public=inputs.signature('global_aws_pricing', public), project_id=source['migration_project_id'])
    if not proof['source'] or not proof['settings'] or not proof['public'] or (
            source['aws_connection_id'] is not None and (not proof['connection'] or not proof['pricing'])):
        raise ValueError('Incomplete financial context identity')
    expected = [('sources', source_id, proof['source'])]
    for kind, row, signature in (('runtime_settings', settings_row, proof['settings']),
            ('aws_connections', connection_row, proof['connection']), ('cost_pricing', pricing_row, proof['pricing']),
            ('global_aws_pricing', public_row, proof['public'])):
        if row is not None:
            expected.append((kind, row['id'], signature))
    # These are at most five PK point reads. Grouped type predicates retain
    # the same namespace/entity prefix used by the transactional ledger.
    rows = {(kind, identity):json.loads(raw) for kind, identity, raw in connection.execute(select(
        rm.ledger.c.entity_type, rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == current['tenant_id'], rm.entity_predicate(rm.ledger,
                [(kind, identity) for kind, identity, _signature in expected])))}
    for kind, identity, signature in expected:
        row = rows.get((kind, identity))
        if (not isinstance(row, dict) or type(row.get('cost_input_version')) is not int
                or row['cost_input_version'] != inputs.VERSION or row.get('cost_input_signature') != signature):
            raise rm.ProjectionUnavailable('Versão financeira ainda não aplicada.')
    if rows[('sources', source_id)].get('p') != source['migration_project_id']:
        raise rm.ProjectionUnavailable('Pertencimento financeiro ainda não aplicado.')
    rates = json.loads(public['rates_json'])
    context = dict(version=VERSION, source_id=source_id, project_id=source['migration_project_id'],
        source_name=source['name'], connection_id=source['aws_connection_id'],
        connection_label=connection_row['label'] if connection_row else None,
        settings={key:settings[key] for key in SETTING_FIELDS},
        pricing={key:pricing[key] for key in ('currency', 'expected_restore_poll_cycles',
            'include_aws_transfer_out', 'include_oci_costs', *estimator.RATE_FIELDS)} if pricing else None,
        public=dict(currency=public['currency'], rates=rates), proof=proof, input_version=inputs.digest(proof))
    context['payload_hash'] = inputs.digest(context)
    validate(context)
    return context


def validate(value):
    fields = {'version', 'source_id', 'project_id', 'source_name', 'connection_id', 'connection_label',
        'settings', 'pricing', 'public', 'proof', 'input_version', 'payload_hash'}
    if (not isinstance(value, dict) or set(value) != fields or type(value['version']) is not int
            or value['version'] != VERSION or inputs.digest(value['proof']) != value['input_version']
            or inputs.digest({key:item for key,item in value.items() if key != 'payload_hash'}) != value['payload_hash']):
        raise ValueError('Invalid financial parent context')
    if (type(value['source_id']) is not int or value['source_id'] <= 0 or not isinstance(value['source_name'], str)
            or len(value['source_name']) > 256 or (value['connection_label'] is not None and
                (not isinstance(value['connection_label'], str) or len(value['connection_label']) > 256))):
        raise ValueError('Invalid financial parent identity')
    if any(item is not None and (type(item) is not int or item <= 0) for item in (value['project_id'], value['connection_id'])):
        raise ValueError('Invalid financial parent owner')
    settings = value['settings']
    if (not isinstance(settings, dict) or set(settings) != set(SETTING_FIELDS)
            or type(settings['multipart_part_size_mib']) is not int or not 16 <= settings['multipart_part_size_mib'] <= 512
            or any(type(settings[key]) is not bool for key in SETTING_FIELDS if key != 'multipart_part_size_mib')):
        raise ValueError('Invalid financial parent settings')
    public, pricing = value['public'], value['pricing']
    if not isinstance(public, dict) or set(public) != {'currency', 'rates'} or not isinstance(public['rates'], dict):
        raise ValueError('Invalid financial parent public rates')
    if pricing is not None:
        keys = {'currency', 'expected_restore_poll_cycles', 'include_aws_transfer_out', 'include_oci_costs', *estimator.RATE_FIELDS}
        if (not isinstance(pricing, dict) or set(pricing) != keys
                or type(pricing['expected_restore_poll_cycles']) is not int or not 0 <= pricing['expected_restore_poll_cycles'] <= 2**31-1
                or any(type(pricing[key]) is not bool for key in ('include_aws_transfer_out', 'include_oci_costs'))):
            raise ValueError('Invalid financial parent override')
    for currency in (public['currency'], pricing['currency'] if pricing else public['currency']):
        if not isinstance(currency, str) or not currency.isascii() or not currency.isalpha() or not 3 <= len(currency) <= 8:
            raise ValueError('Invalid financial parent currency')
    if any(rate is None for rate in public['rates'].values()):
        raise ValueError('Invalid financial parent public rate')
    for rate in [*value['public']['rates'].values(),
            *([value['pricing'][field] for field in estimator.RATE_FIELDS] if value['pricing'] else [])]:
        if rate is not None and (type(rate) not in (int, float) or not math.isfinite(rate) or rate < 0):
            raise ValueError('Invalid financial parent rate')
    if not set(value['public']['rates']) <= set(estimator.RATE_FIELDS):
        raise ValueError('Unknown financial parent rate')
    return value


def estimate(context, wave, wave_units, source_units):
    validate(context)
    pricing = dict(context['pricing'], reference='', updated_at=None) if context['pricing'] is not None else None
    settings = context['settings']
    return estimator.estimate_wave(wave_id=wave['wave_id'], restore_tier=wave['restore_tier'], restore_days=wave['restore_days'],
        connection_id=context['connection_id'], connection_label=context['connection_label'] if context['connection_label'] is not None else 'AWS public Price List (test execution)',
        pricing=pricing, public=context['public'], multipart_part_mib=wave_units['part_mib'],
        preserve_s3_tags=settings['preserve_s3_tags'], cost_include_aws_transfer_out=settings['cost_include_aws_transfer_out'],
        quantities=wave_units['metrics'], source_objects=source_units['metrics'].get('objects', 0),
        observed_temp_gib_months=wave_units['observed_gib_months'])
