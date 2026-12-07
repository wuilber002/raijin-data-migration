"""Query-free packet invariants for the private board input protocol."""
from datetime import datetime, timedelta, timezone

import pytest

from app import console_read_models as rm, console_flight_board_inputs as board


def packet():
    at = datetime(2026, 10, 1, 1, 2, 3, 456789, tzinfo=timezone.utc)
    row = dict.fromkeys(rm.OBJECT_FIELDS)
    row.update(source_id=1, wave_id=2, size_bytes=123, state='DISCOVERED', is_current_revision=False,
        storage_class='STANDARD', transfer_progress_bytes=0, transfer_elapsed_seconds=0,
        transfer_started_at=None, restore_requested_at=None, restored_at=at,
        transferred_at=None, restore_expires_at=at+timedelta(days=1),
        integrity_error=None, integrity_verified_at=None)
    return rm._encode_payload('objects', row)


def test_packet_reuses_existing_unconditional_completion_evidence():
    value = packet()
    assert 'fact_restored_at' not in value  # Report contract is unchanged without a request.
    assert board.contributions(value)=={('wave', 2, board.DIMENSION):dict(
        objects=1, restored_objects=1, transferred_objects=0)}
    alias = board.aliases('objects', value)[board.ALIAS]
    assert alias['fact_restored_at']==value['completion_input']['restored_at']
    assert alias['expiry_accounted'] is True
    assert board.encode('waves', {})=={} and board.aliases('waves', value)=={}


@pytest.mark.parametrize('version', [None, True, False, 0, 2, '1'])
def test_old_future_or_boolean_versions_are_unknown_not_covered_zero(version):
    value = packet(); value['board_input_version']=version
    assert board.contributions(value)=={}
    assert board.aliases('objects', value)=={board.ALIAS:None}


@pytest.mark.parametrize('change', ['completion-missing','owner-mismatch','restored-mismatch',
    'invalid-expiry','overlong-expiry','transferred-with-pending-expiry','completion-mismatch','missing-x'])
def test_corrupt_known_version_contributes_a_compensable_unknown_and_removes_alias(change):
    value = packet()
    if change=='completion-missing': del value['completion_input']
    if change=='owner-mismatch': value['completion_input']['wave_id']=3
    if change=='restored-mismatch': value['r']+=1
    if change=='invalid-expiry': value['board_pending_expiry_at']='not-a-date'
    if change=='overlong-expiry': value['board_pending_expiry_at']='x'*65
    if change=='transferred-with-pending-expiry':
        value['x']=value['r']; value['fact_completed_at']=value['completion_input']['restored_at']
    if change=='completion-mismatch': value['x']=value['r']
    if change=='missing-x': del value['x']
    assert board.contributions(value)=={('wave',2,board.DIMENSION):dict(objects=1,invalid_objects=1)}
    assert board.aliases('objects', value)=={board.ALIAS:None}


def test_unassigned_and_deleted_objects_never_keep_board_aliases_or_wave_counters():
    value = packet(); value['w']=None; value['completion_input']['wave_id']=None
    assert board.contributions(value)=={} and board.aliases('objects',value)=={board.ALIAS:None}
    assert board.contributions(None)=={} and board.aliases('objects',None)=={board.ALIAS:None}
