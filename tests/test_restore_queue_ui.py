"""Execute the actual restore-row helpers without a browser or API calls."""

from pathlib import Path
import shutil
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]


def run_helpers(checks):
    node = shutil.which("node")
    if node is None:
        pytest.skip("Node.js is needed to execute restore queue UI helpers")
    page = (ROOT / "app/static/index.html").read_text(encoding="utf-8")
    start = page.index("    const monitorCopy=")
    helpers = page[start:page.index("    const fixedBytes=", start)]
    prelude = r"""
const assert = require('node:assert/strict');
const i18next = require('./app/static/vendor/i18next-26.0.0.min.js');
i18next.init({
  lng:'pt-BR', fallbackLng:false, initAsync:false, keySeparator:false, nsSeparator:false,
  interpolation:{escapeValue:false},
  resources:{'pt-BR':{translation:require('./app/static/locales/pt-BR.json')},
             'en-US':{translation:require('./app/static/locales/en-US.json')}}
});
const window = {t:(key,values)=>i18next.t(key,values)};
const document = {addEventListener:()=>{}};
const now = Date.parse('2026-12-01T20:00:00Z');
Date.now = () => now;
const fmt = n => String(n);
const duration = n => `${n}s`;
const when = n => n;
const escape = text => String(text).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;').replaceAll('"','&quot;');
"""
    subprocess.run([node, "-e", prelude + helpers + checks], cwd=ROOT, check=True, text=True)


def test_restore_wave_link_only_displays_id_and_keeps_full_name_in_tooltip():
    run_helpers(r"""
const markup = waveLink({wave_id: 64, wave_name:'full-"wave"-<64>', source_name:'hidden-source'});
assert.ok(markup.includes('<strong>#64</strong></button>'));
assert.ok(markup.includes('data-tooltip-title="Projeto: Não informado"'));
assert.ok(markup.includes('Source: hidden-source&#10;Wave: (64) full-&quot;wave&quot;-&lt;64&gt;'));
assert.ok(markup.includes('onclick="showQueuedRestore(64)"'));
assert.ok(!markup.includes('<em'));
""")


def test_restore_clocks_count_in_opposite_directions_and_handle_missing_dates():
    run_helpers(r"""
const past='2026-12-01T19:59:00Z', future='2026-12-01T20:01:00Z';
assert.equal(restoreClockText('elapsed', past), 'Decorrido: 60s');
assert.equal(restoreClockText('remaining', future), 'Falta 60s');
Date.now=()=>now+1000;
assert.equal(restoreClockText('elapsed', past), 'Decorrido: 61s');
assert.equal(restoreClockText('remaining', future), 'Falta 59s');
assert.equal(restoreClockText('remaining', past), '0s · aguardando liberação');
assert.equal(restoreClockText('elapsed', future), 'Decorrido: 0s');
assert.equal(restoreClockText('remaining', null), 'Sem previsão');
assert.equal(restoreClockText('remaining', 'invalid'), 'Sem previsão');
assert.equal(restoreClockText('elapsed', null), '—');
i18next.changeLanguage('en-US');
assert.equal(restoreClockText('elapsed', past), 'Elapsed: 61s');
assert.equal(restoreClockText('remaining', future), '59s remaining');
i18next.changeLanguage('pt-BR');
assert.equal(restoreClockText('remaining', future), 'Falta 59s');
""")


def test_scheduled_restore_uses_planned_time_not_wave_age_and_elapsed_uses_request():
    run_helpers(r"""
const planned = restoreStateCell({operational_state:'RESTORE SCHEDULED',
    planned_restore_at:'2026-12-01T20:01:00Z', operational_state_elapsed_seconds:86400,
    operational_state_since:'2026-11-30T20:00:00Z'});
assert.ok(planned.includes('data-restore-clock="remaining"'));
assert.ok(planned.includes('Falta 60s'));
assert.ok(!planned.includes('86400s'));
assert.ok(planned.includes('depende da liberação'));
assert.ok(restoreStateCell({status:'RESTORE_SCHEDULED'}).includes('Sem previsão'));
const active=restoreStateCell({status:'RESTORING', operational_state_since:'2026-12-01T19:59:55Z',
    restore:{requested_at:'2026-12-01T19:59:00Z'}});
assert.ok(active.includes('data-restore-clock="elapsed"'));
assert.ok(active.includes('Decorrido: 60s'));
""")


def test_tick_updates_only_text_and_preserves_missing_clock_and_expiry():
    run_helpers(r"""
const elapsed={dataset:{restoreClock:'elapsed',clockAt:'2026-12-01T19:59:00Z'}};
const remaining={dataset:{restoreClock:'remaining',clockAt:'2026-12-01T20:01:00Z'}};
const missing={dataset:{restoreClock:'elapsed',clockAt:''}, textContent:'—'};
const expiry={dataset:{expiryAt:'2026-12-01T20:02:00Z'}};
const target={querySelectorAll:selector=>selector==='.wave-expiry-icon'?[]:
    selector.includes('data-expiry-at')?[expiry]:[elapsed,remaining,missing]};
refreshRestoreCountdowns(target);
assert.equal(elapsed.textContent,'Decorrido: 60s');
assert.equal(remaining.textContent,'Falta 60s');
assert.equal(missing.textContent,'—');
assert.equal(expiry.textContent,'120s');
Date.now=()=>now+1000;
refreshRestoreCountdowns(target);
assert.equal(elapsed.textContent,'Decorrido: 61s');
assert.equal(remaining.textContent,'Falta 59s');
assert.equal(expiry.textContent,'119s');
""")
