import zipfile

import pytest

from app.diagnostic_telemetry import BLOCK, write_logs


@pytest.mark.parametrize('selection', [[], ['transfer'], ['controller'], ['transfer','controller']])
def test_podman_and_journal_telemetry_are_optional_and_bounded(tmp_path, selection):
    log=tmp_path/'log'
    ordinary=b'A'*(BLOCK*2)+b' mentions RAIJU_TRANSFER_TIMING in a message\n'
    podman=b'2026-12-20T12:31:59.010203000-03:00 RAIJU_TRANSFER_TIMING {"n":1}\n'
    journal=b'2026-12-20T12:31:59-0300 machine raijin-transfer-worker[888]: RAIJU_TRANSFER_TIMING {"n":1}\n'
    control=b'2026-12-20T12:31:59-0300 machine raijin-raikou-shin[88]: RAIJIN_REPLAN_TIMING {"extra":"' + b'b'*BLOCK + b'"}\n'
    raw=ordinary+podman+journal+control+b'end'
    log.write_bytes(raw)
    with zipfile.ZipFile(tmp_path/'archive.zip','w') as bundle:
        counts=write_logs(bundle,log,selection)
    assert log.read_bytes()==raw
    with zipfile.ZipFile(tmp_path/'archive.zip') as bundle:
        assert bundle.read('application-log.txt')==ordinary+b'end'
        assert set(counts)==set(selection)
        for key,expected in [('transfer',podman+journal),('controller',control)]:
            path=f'telemetry/{key}.log'
            if key in selection:
                assert bundle.read(path)==expected
                assert counts[key]==expected.count(b'\n')
            else:
                assert path not in bundle.namelist()


def test_empty_period_reports_zero_without_empty_file(tmp_path):
    log=tmp_path/'log'
    log.write_bytes(b'no recent timing')
    with zipfile.ZipFile(tmp_path/'archive.zip','w') as bundle:
        assert write_logs(bundle,log,['transfer'])=={'transfer':0}
        assert bundle.namelist()==['application-log.txt']
