from datetime import datetime, timedelta, timezone
from pathlib import Path
import runpy

import pytest


module = runpy.run_path(str(Path(__file__).parents[1] / 'scripts/summarize-panel-wait.py'))
summarize = module['summarize']


def watch():
    start = datetime(2026, 12, 27, tzinfo=timezone.utc)
    for i in range(61):
        at = start + timedelta(seconds=10*i)
        for panel in module['FAMILIES']:
            job = ['9', '0', '0', ''] if i == 1 else ['', '', '', '']
            yield [str(at), panel, '8', str(i*10), *job, 'generation-a', str(12+i), 't', 't',
                   '60', str(module['CONTRACT_VERSION'])]


def aligned(rows):
    yield 'sampled_at | family | content_version'
    yield '--------+----------'
    for row in rows:
        yield ' | '.join(row)
    yield '(6 rows)'


def test_control_advances_even_when_content_is_unchanged(capsys):
    assert summarize(aligned(watch()))
    output = capsys.readouterr().out
    assert 'controle=12->72 lacunas=-' in output
    assert 'heartbeat_max_s=60' in output
    assert 'transfer-queue 61 1 0 60 0 0 0 0' in output


@pytest.mark.parametrize('change, expected', [
    (lambda rows: rows[:-6], 'SHORT_WINDOW'),
    (lambda rows: rows[:6]+rows[18:], 'INTERVAL'),
    (lambda rows: rows[1:], 'PARTIAL_SAMPLE'),
    (lambda rows: [row[:8] for row in rows], 'NO_CONTROL'),
    (lambda rows: [row[:12] for row in rows], 'NO_HEARTBEAT_OR_CONTRACT'),
    (lambda rows: [row[:12]+['61']+row[13:] for row in rows], 'HEARTBEAT'),
    (lambda rows: [rows[0][:12]+['5']+rows[0][13:]]+rows[1:], 'HEARTBEAT'),
    (lambda rows: [rows[0][:13]+['99']]+rows[1:], 'SNAPSHOT_CONTRACT'),
    (lambda rows: [rows[0][:2]+['13']+rows[0][3:]]+rows[1:], 'FUTURE_SNAPSHOT'),
    (lambda rows: [row[:9]+['12']+row[10:] for row in rows], 'NO_OBSERVED_PROGRESS'),
    (lambda rows: [rows[0][:8]+['previous']+rows[0][9:]]+rows[1:], 'CONTROL_RESET'),
    (lambda rows: [rows[0][:11]+['f']]+rows[1:], 'CONTROL_OR_GENERATION'),
    (lambda rows: [rows[0][:2]+['']+rows[0][3:]]+rows[1:], 'SNAPSHOT'),
])
def test_insufficient_observations_never_claim_coverage(change, expected, capsys):
    assert not summarize(aligned(change(list(watch()))))
    assert expected in capsys.readouterr().out


def test_duplicate_read_is_not_a_second_measurement():
    row = next(watch())
    with pytest.raises(ValueError):
        summarize(aligned([row, row]))
