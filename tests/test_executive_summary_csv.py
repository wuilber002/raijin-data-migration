"""Versioned contracts of the common executive CSV renderer."""
from copy import deepcopy
import csv
from dataclasses import FrozenInstanceError
from datetime import datetime,timezone
from decimal import Inexact,localcontext
import hashlib
import io

import pytest

from app import executive_summary_csv as renderer


def source(identity=1,*,size=3,confirmed=1,name='source',count=2,delivered=1,copied=0):
    return dict(source_id=identity,source_name=name,
        aws=dict(account_id='001234567890',region='sa-east-1',bucket_name='bucket',
            bucket_tier='STANDARD / GLACIER / STANDARD',bucket_files=count,bucket_size_bytes=size),
        oci=dict(bucket_files=delivered,bucket_size_bytes=confirmed),
        inventory_status='COMPLETE',inventory_generation='b'*32,inventory_completed_at='2026-12-07T00:00:00Z',
        partial_inventory=dict(is_rediscovery=False,awaiting_publication=False),
        source_last_transfer_unix_timestamp=copied,percentage=dict(size=-9999))


def point(rows=None):
    rows=[source()] if rows is None else rows
    return dict(project_id=7,project_name='project é',source_count=len(rows),sources=rows,inventory_available=True,
        total_files=sum(r['aws']['bucket_files'] for r in rows),
        total_size_bytes=sum(r['aws']['bucket_size_bytes'] for r in rows),
        total_oci_files=sum(r['oci']['bucket_files'] for r in rows),
        total_oci_size_bytes=sum(r['oci']['bucket_size_bytes'] for r in rows),
        read_model=dict(availability='AVAILABLE',reason_codes=[],contract_version=renderer.CONTRACT_VERSION,
            generation='a'*32,version=42,computed_at='2026-12-07T09:10:11+05:30'))


def parsed(artifact):return list(csv.reader(io.StringIO(artifact.body.decode('utf-8-sig'),newline='')))


def test_exact_required_header_small_bytes_decimal_percent_epoch_zero_and_reference():
    raw=point();before=deepcopy(raw);artifact=renderer.render(raw)
    assert artifact.body.startswith(b'\xef\xbb\xbf') and artifact.body.count(b'\xef\xbb\xbf')==1
    header,record=parsed(artifact)
    assert tuple(header)==renderer.HEADERS and len(header)==len(record)==16
    assert record==['33.333333','001234567890','sa-east-1','bucket','GLACIER|STANDARD','2',
        '0.000000003','3 B','1','0.000000001','1 B','0','AVAILABLE','','','']
    assert artifact.csv_version==3
    assert artifact.project_id==7 and artifact.project_name=='project é' and artifact.rows==1
    assert artifact.computed_at=='2026-12-07T03:40:11Z' and artifact.generation=='a'*32 and artifact.version==42
    assert artifact.inventory_generations==((1,'b'*32),)
    assert artifact.format_policy==(6,2)
    assert artifact.sha256==hashlib.sha256(artifact.body).hexdigest() and raw==before
    assert renderer.render(raw)==artifact
    with pytest.raises(FrozenInstanceError):artifact.rows=2


@pytest.mark.parametrize('size,gb,display',[(0,'0','0 B'),(1,'0.000000001','1 B'),
    (1000,'0.000001','1 KB'),(999999,'0.000999999','1 MB'),(10**6,'0.001','1 MB'),
    (10**9,'1','1 GB'),(5*10**12,'5000','5 TB'),(10**15,'1000000','1 PB'),
    (2**53+7,'9007199.254740999','9.01 PB'),(10**24,'1000000000000000','1 YB')])
def test_gb_is_exact_si_and_display_never_uses_binary_units(size,gb,display):
    row=source(size=size,confirmed=size,count=1,delivered=1)
    record=parsed(renderer.render(point([row])))[1]
    assert record[0]==('100' if size else '0')
    assert record[6]==record[9]==gb and record[7]==record[10]==display
    assert 'e' not in record[6].lower() and ',' not in record[6]


def test_empty_inventory_and_adoption_without_copy_have_blank_timestamp_not_fake_zero():
    empty=source(size=0,confirmed=0,count=0,delivered=0,copied=None);empty['aws']['bucket_tier']='—'
    adopted=source(2,size=17,confirmed=17,copied=None,name='already present')
    records=parsed(renderer.render(point([empty,adopted])))[1:]
    assert records[0][11]==records[1][11]==''
    assert records[0][0]=='100' and records[1][0]=='0'  # Source-name ordering, not input order.
    assert records[1][4]=='' and records[1][5:11]==['0','0','0 B','0','0','0 B']


def test_same_snapshot_is_identical_for_manual_scheduled_and_reordered_members():
    raw=point([source(2,name='b'),source(1,name='a')]);manual=renderer.render(raw)
    raw['sources'].reverse();scheduled=renderer.render(raw)
    assert manual==scheduled and manual.inventory_generations==((1,'b'*32),(2,'b'*32))
    raw['sources'][0]['aws']['bucket_size_bytes']=9999
    assert parsed(manual)[1][6]=='0.000000003'


@pytest.mark.parametrize('value',['=HYPERLINK("bad")','+cmd','-1+2','@SUM(1)',
    '\t=cmd',' \ufeff\t+cmd','\n@cmd'])
def test_csv_escaping_also_neutralizes_spreadsheet_formulas_after_whitespace(value):
    raw=point();raw['sources'][0]['aws']['bucket_name']=value
    record=parsed(renderer.render(raw))[1]
    assert record[3]=="'"+value


def test_unicode_commas_quotes_and_newlines_have_normal_csv_escaping():
    raw=point();raw['sources'][0]['aws']['bucket_name']='bucket-é,"汉字"\n😀'
    assert parsed(renderer.render(raw))[1][3]=='bucket-é,"汉字"\n😀'


@pytest.mark.parametrize('availability',['STALE','PREPARING','ERROR','future'])
def test_unavailable_points_are_not_new_current_artifacts(availability):
    raw=point();raw['read_model']['availability']=availability
    with pytest.raises(renderer.Unavailable,match='^EXECUTIVE_SNAPSHOT_NOT_CURRENT$'):renderer.render(raw)


@pytest.mark.parametrize('field',['is_rediscovery','awaiting_publication'])
def test_last_complete_during_rediscovery_cannot_be_mislabeled_as_new_current(field):
    raw=point();raw['sources'][0]['partial_inventory'][field]=True
    with pytest.raises(renderer.Unavailable,match='^EXECUTIVE_INVENTORY_NOT_CURRENT$'):renderer.render(raw)


@pytest.mark.parametrize('damage',['missing-source','duplicate-source','project-total','unknown-total','future-contract',
    'bool-contract','invalid-generation','invalid-date','invalid-inventory-date','bool-size','float-size','negative-size',
    'excess-coverage','invalid-account','numeric-account','float-epoch','millisecond-epoch','missing-field',
    'contradictory-health','partial-flag-not-bool','invalid-tiers'])
def test_malformed_incomplete_or_inconsistent_points_fail_atomically_with_sanitized_code(damage):
    raw=point();row=raw['sources'][0]
    if damage=='missing-source':raw['sources']=[]
    elif damage=='duplicate-source':raw['sources'].append(deepcopy(row));raw['source_count']=2
    elif damage=='project-total':raw['total_size_bytes']+=1
    elif damage=='unknown-total':raw['inventory_available']=False
    elif damage=='future-contract':raw['read_model']['contract_version']=999
    elif damage=='bool-contract':raw['read_model']['contract_version']=True
    elif damage=='invalid-generation':raw['read_model']['generation']='not a generation'
    elif damage=='invalid-date':raw['read_model']['computed_at']='secret invalid date'
    elif damage=='invalid-inventory-date':row['inventory_completed_at']='secret invalid date'
    elif damage=='bool-size':row['aws']['bucket_size_bytes']=True
    elif damage=='float-size':row['aws']['bucket_size_bytes']=3.
    elif damage=='negative-size':row['aws']['bucket_size_bytes']=-1
    elif damage=='excess-coverage':row['oci']['bucket_size_bytes']=4
    elif damage=='invalid-account':row['aws']['account_id']='secret account'
    elif damage=='numeric-account':row['aws']['account_id']=123456789012
    elif damage=='float-epoch':row['source_last_transfer_unix_timestamp']=1.5
    elif damage=='millisecond-epoch':row['source_last_transfer_unix_timestamp']=1796614811000
    elif damage=='missing-field':del row['aws']
    elif damage=='contradictory-health':raw['read_model']['reason_codes']=['SUSPENDED']
    elif damage=='partial-flag-not-bool':row['partial_inventory']['is_rediscovery']=0
    elif damage=='invalid-tiers':row['aws']['bucket_tier']='STANDARD / '
    with pytest.raises(renderer.Unavailable,match='^EXECUTIVE_(SNAPSHOT_INVALID|INVENTORY_NOT_COMPLETE)$') as error:
        renderer.render(raw)
    assert 'secret' not in str(error.value)


@pytest.mark.parametrize('policy',[False,0,{},'en-US'])
def test_invalid_policy_is_not_silently_replaced_with_defaults(policy):
    with pytest.raises(ValueError,match='EXECUTIVE_CSV_FORMAT_INVALID'):renderer.render(point(),policy=policy)


def test_explicit_format_does_not_depend_on_global_decimal_context():
    with localcontext() as context:
        context.prec=3
        context.traps[Inexact]=True
        context.Emax=2
        record=parsed(renderer.render(point(),policy=renderer.Format(percent_places=2,display_places=0)))[1]
    assert record[0]=='33.33' and record[6]=='0.000000003'


def test_known_numeric_pre_epoch_timestamp_is_not_formula_escaped():
    raw=point();raw['sources'][0]['source_last_transfer_unix_timestamp']=-1
    assert parsed(renderer.render(raw))[1][11]=='-1'


def test_project_without_sources_has_header_only_and_known_zero_totals():
    artifact=renderer.render(point([]))
    assert parsed(artifact)==[list(renderer.HEADERS)] and artifact.rows==0


def partial_point():
    raw=point([source(),source(2,name='blocked')])
    row=raw['sources'][1]
    row.update(inventory_status='UNKNOWN',inventory_generation=None,inventory_completed_at=None,
        source_last_transfer_unix_timestamp=None,
        summary=dict(state='BLOCKED',reason_code='DISCOVERY_FAILED',message='AWS PermanentRedirect: revise o endpoint.'))
    for cloud in ('aws','oci'):
        row[cloud].update(bucket_files=None,bucket_size_bytes=None)
    raw.update(inventory_available=False,
        coverage=dict(state='PARTIAL',available_sources=1,blocked_sources=1,preparing_sources=0,total_sources=2))
    raw['available_totals']=dict(total_files=2,total_size_bytes=3,total_oci_files=1,total_oci_size_bytes=1)
    for key in raw['available_totals']:raw[key]=None
    return raw


def test_partial_csv_keeps_all_members_and_never_invents_zeros():
    raw=partial_point();before=deepcopy(raw)
    artifact=renderer.render(raw);records=parsed(artifact)
    assert artifact.rows==2 and artifact.csv_version==3 and raw==before
    assert len(records)==3 and all(len(record)==16 for record in records)
    good=next(record for record in records[1:] if record[12]=='AVAILABLE')
    blocked=next(record for record in records[1:] if record[12]=='BLOCKED')
    assert good[5]=='2' and 'PermanentRedirect' in blocked[13]
    assert blocked[0]=='' and all(value=='' for value in blocked[5:12])
    assert artifact.body.startswith(renderer.HEADER_BYTES)


def test_copy_estimates_append_exact_seconds_without_changing_bucket_or_scheduled_format():
    raw=partial_point()
    copy_points={'1':dict(remaining_seconds=0,total_seconds=3601),
                 '2':dict(remaining_seconds=1,total_seconds=2)}
    header,*rows=parsed(renderer.render(raw,copy_points=copy_points))
    assert header[-2:]==['ESTIMATED_REMAINING_SECONDS','ESTIMATED_TOTAL_COPY_SECONDS']
    records={row[12]:row for row in rows}
    assert records['AVAILABLE'][3]=='bucket'
    assert records['AVAILABLE'][-2:]==['0','3601']
    assert records['BLOCKED'][-2:]==['','']
    old=renderer.render(raw,legacy=True)
    assert old.csv_version==2 and old.body.startswith(renderer.V2_HEADER_BYTES)
    assert [row[:-2] for row in rows]==parsed(old)[1:]


@pytest.mark.parametrize('damage',['unknown-as-zero','lying-coverage','boolean-count','fake-total',
    'partial-sum','missing-reason','unknown-status','historic-as-current','no-coverage'])
def test_partial_contract_still_fails_closed_on_inconsistent_evidence(damage):
    raw=partial_point();row=raw['sources'][1]
    if damage=='unknown-as-zero':row['aws']['bucket_files']=0
    elif damage=='lying-coverage':raw['coverage']['available_sources']=2
    elif damage=='boolean-count':raw['coverage']['blocked_sources']=True
    elif damage=='fake-total':raw['total_files']=2
    elif damage=='partial-sum':raw['available_totals']['total_files']=4
    elif damage=='missing-reason':row['summary']['message']=''
    elif damage=='unknown-status':row['summary']['state']='READY'
    elif damage=='historic-as-current':row['inventory_completed_at']='2026-12-08T00:00:00Z'
    elif damage=='no-coverage':del raw['coverage']
    with pytest.raises(renderer.Unavailable,match='^EXECUTIVE_'):
        renderer.render(raw)


def test_sqlite_naive_utc_reference_matches_postgres_aware_reference():
    raw=point();raw['read_model']['computed_at']=datetime(2026,12,7,3,40,11)
    sqlite=renderer.render(raw)
    raw['read_model']['computed_at']=datetime(2026,12,7,3,40,11,tzinfo=timezone.utc)
    assert renderer.render(raw)==sqlite


def test_renderer_has_no_web_database_cloud_or_filesystem_imports():
    import ast
    from pathlib import Path
    root=ast.parse(Path(renderer.__file__).read_text())
    modules=[node.module for node in ast.walk(root) if isinstance(node,ast.ImportFrom)]
    modules.extend(alias.name for node in ast.walk(root) if isinstance(node,ast.Import) for alias in node.names)
    assert set(modules)<={'csv','dataclasses','datetime','decimal','hashlib','io','re','app.console_read_contracts'}
