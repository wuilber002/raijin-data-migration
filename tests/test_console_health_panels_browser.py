"""Independent initial/manual reads, host unknowns and stable health UX."""

import json
import os
import mimetypes
from pathlib import Path
from urllib.parse import urlsplit

import pytest

from test_console_panel_reads_browser import page, script

pytestmark = pytest.mark.skipif(os.getenv("RAIJIN_TEST_BROWSER") != "1", reason="Opt-in Chromium tests")


@pytest.mark.parametrize('locale,help_text', [('en-US','Last sample:'),('pt-BR','Última amostra:')])
def test_shared_lane_rate_expires_without_refresh(health,locale,help_text):
    health.evaluate("""async locale=>{
      window.raijinLocale=()=>locale;
      Object.assign(ops.activity,{transfer_live_window_seconds:null,transfer_live_mbps:2021.53,
        transfer_sample_at:new Date().toISOString(),transfer_sample_valid_until:new Date(Date.now()+1500).toISOString()});
      await RaijinHealthPanels.refreshCore();
    }""",locale)
    card=health.locator('[data-activity-metric="transfer-live"]')
    assert '15s' not in card.inner_text()
    assert help_text in card.locator('..').locator('.help').get_attribute('data-help')
    assert card.locator('.activity-primary-value').inner_text()=='2021.53'
    card.get_by_text('No sample' if locale=='en-US' else 'Sem amostra', exact=True).wait_for()
    assert not card.get_by_role('status').count()


def test_observed_copy_replaces_false_idle_summary(health):
    health.evaluate("""async()=>{
      document.querySelector('#view-queue').insertAdjacentHTML('beforeend',
        '<div class="raiju-progress"><h4 class="lane-raijus">0 copying</h4><div><div class="raiju-sources">Idle</div></div></div>');
      window.raijinLocale=()=> 'en-US';
      Object.assign(ops.activity,{transfer_health:{ownership:1,ownership_keys:['1:2']},transfer_worker_rates:{'1:2':81,'3:4':90},
        transfer_observed_waves:{'1:2':154,'3:4':152},transfer_sample_at:new Date().toISOString(),
        transfer_sample_valid_until:new Date(Date.now()+15000).toISOString()});
      await RaijinHealthPanels.refreshCore();
    }""")
    assert 'valid lease' in health.inner_text('#alerts')
    assert '#154 · 81 Mbps' in health.inner_text('.raiju-observed')
    assert '#152' not in health.inner_text('.raiju-observed')
    assert not health.locator('.lane-raijus').is_visible()
    health.evaluate("""async()=>{
      Object.assign(ops.activity,{transfer_health:{},transfer_observed_waves:{},transfer_worker_rates:{}});
      ops.time='recovered';
      await RaijinHealthPanels.refreshCore();
    }""")
    assert health.locator('.lane-raijus').is_visible()
    assert not health.locator('.raiju-observed').count()


def test_roster_grace_tracks_each_attempt_and_resets_on_expiry(health):
    health.evaluate("""()=>{
      document.querySelector('#view-queue').insertAdjacentHTML('beforeend',
        '<div class="raiju-progress"><h4 class="lane-raijus">Copying</h4><div><div class="raiju-card copying" data-sample-key="1:1"></div></div></div>');
      const start=Date.now();
      window.frame=(seconds, extra={})=>{
        Date.now=()=>start+seconds*1000;
        Object.assign(ops.activity,{transfer_health:{},transfer_worker_rates:{'1:1':92,'2:1':81,'3:1':52},
          transfer_observed_waves:{'1:1':152,...extra},transfer_sample_at:new Date(Date.now()).toISOString(),
          transfer_sample_valid_until:new Date(Date.now()+15000).toISOString()});
        RaijinHealthPanels.acceptOperations(ops);
      };
      frame(0,{'3:1':153}); frame(10,{'2:1':154}); frame(20,{'2:1':154});
      frame(30,{'2:1':154,'3:1':153}); frame(39,{'2:1':154,'3:1':153});
    }""")
    notice = health.locator('.raiju-observed')
    assert not notice.count() and health.locator('.lane-raijus').is_visible()
    health.evaluate("frame(40,{'2:1':154,'3:1':153})")
    assert 'lista atual: 1' in notice.inner_text()
    assert notice.inner_text().split('Queue. ')[1] == '#154 · 81 Mbps'
    health.evaluate("""()=>{window.raijinLocale=()=>'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'));}""")
    assert 'current list: 1' in notice.inner_text()
    health.evaluate("frame(41,{'3:1':153})")
    assert not notice.count()
    health.evaluate("frame(65,{'3:1':153})")
    assert not notice.count()


def test_transfer_health_alerts(health):
    health.evaluate("""async()=>{
      Object.assign(ops.activity,{transfer_health:{blocked:3,stalled:5},
        transfer_sample_valid_until:new Date(Date.now()+15000).toISOString()});
      await RaijinHealthPanels.refreshCore();
    }""")
    assert 'PostgreSQL' in health.inner_text('#alerts')
    assert 'sem progresso' in health.inner_text('#alerts')
    health.evaluate("""()=>{window.raijinLocale=()=>'en-US';
        document.dispatchEvent(new Event('raijin:language-changed'));}""")
    assert 'without confirmed progress' in health.inner_text('#alerts')
    health.evaluate("""async()=>{
      ops.activity.transfer_health={};
      ops.time='recovered';
      await RaijinHealthPanels.refreshCore();
    }""")
    assert 'PostgreSQL' not in health.inner_text('#alerts')
    assert 'without confirmed progress' not in health.inner_text('#alerts')


def test_multipart_meter_is_per_attempt(health):
    health.evaluate("""async()=>{
      document.querySelector('#view-queue').insertAdjacentHTML('beforeend',
        '<div class="raiju-card copying" data-sample-key="1:2"><span class="raiju-stat"><svg class="raiju-copiedBytes"></svg>37.19 GB</span></div>');
      window.raijinLocale=()=> 'en-US';
      Object.assign(ops.activity,{transfer_sample_at:new Date().toISOString(),
        transfer_sample_valid_until:new Date(Date.now()+15000).toISOString(),
        transfer_worker_rates:{'1:2':81},transfer_multipart:{maximum:8,occupied:20,limit:24,
          workers:{'1:2':{active:4,part_bytes:65536,inflight_bytes:262144}}}});
      await RaijinHealthPanels.refreshCore();
    }""")
    meter = health.locator('.raiju-meter')
    assert meter.locator('rect').count() == 8
    assert meter.locator('rect.active').count() == 4
    assert '20 / 24' in meter.get_attribute('data-popup-text')
    health.evaluate("()=>{window.raijinLocale=()=> 'pt-BR';RaijinHealthPanels.syncRates()}")
    assert 'Partes ativas: 4 / 8' in meter.get_attribute('aria-label')
    health.evaluate("()=>{document.querySelector('.raiju-card').dataset.sampleKey='1:3';RaijinHealthPanels.syncRates()}")
    assert not meter.count()


def test_frame_updates_worker_and_total_together(health):
    health.evaluate("""async()=>{
      document.querySelector('#view-queue').insertAdjacentHTML('beforeend',
        '<input type="checkbox" checked id="activity-auto-refresh"><div class="raiju-card copying" data-sample-key="1:2"><span aria-label="Speed: —"><svg class="raiju-speed"></svg>—</span></div>');
      await RaijinHealthPanels.refreshCore();
      RaijinPanelReads.fetchLong=async()=>({transfer_live_mbps:81,transfer_worker_rates:{'1:2':81},
        transfer_live_window_seconds:15,transfer_sample_at:new Date().toISOString(),
        transfer_sample_valid_until:new Date(Date.now()+15000).toISOString()});
    }""")
    health.get_by_text('81 Mbps', exact=True).first.wait_for(timeout=9000)
    assert health.locator('.raiju-card.copying').inner_text() == '81 Mbps'
    assert health.locator('[data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == '81'


def test_busy_raijus_wait_for_sample_without_restarting_on_refresh_or_locale_change(health):
    import re
    shell = Path('app/static/index.html').read_text()
    for style in re.findall(r'<style>(.*?)</style>', shell, re.S):
        health.add_style_tag(content=style)
    health.clock.install()
    health.evaluate("""async()=>{
      ops.workers.raiju.busy=5;
      ops.activity.transfer_live_mbps=null;
      ops.raijin_uptime={started_at:'2026-12-27T15:30:00Z'};
      await RaijinHealthPanels.refreshCore();
    }""")
    card = health.locator('[data-activity-metric=transfer-live]')
    spinner = card.get_by_role('status')
    assert spinner.inner_text() == 'Medindo…'
    assert spinner.evaluate("el=>getComputedStyle(el,'::before').animationName") == 'activity-measure'
    assert card.locator('.activity-primary-unit').count() == 0
    health.clock.fast_forward(40000)
    health.evaluate("RaijinHealthPanels.refreshCore()")
    calls = health.evaluate('calls.length')
    health.evaluate("raijinLocale=()=> 'en-US';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert spinner.inner_text() == 'Measuring…'
    assert health.evaluate('calls.length') == calls
    health.emulate_media(reduced_motion='reduce')
    assert spinner.evaluate("el=>getComputedStyle(el,'::before').animationName") == 'none'
    health.clock.fast_forward(20500)
    assert card.locator('.activity-primary-value').inner_text() == 'No sample'
    assert not spinner.count()
    health.evaluate("ops.raijin_uptime.started_at='2026-12-27T15:32:00Z';RaijinHealthPanels.refreshCore()")
    assert spinner.is_visible()
    for rate in (0, 812):
        health.evaluate('rate=>{ops.activity.transfer_live_mbps=rate;return RaijinHealthPanels.refreshCore()}', rate)
        assert not spinner.count()
        assert card.locator('.activity-primary-value').inner_text() == str(rate)
        assert card.locator('.activity-primary-unit').inner_text() == 'Mbps'
    health.evaluate('ops.activity.transfer_live_mbps=null;RaijinHealthPanels.refreshCore()')
    assert card.locator('.activity-primary-value').inner_text() == 'No sample'


def test_idle_or_failed_read_does_not_claim_a_measurement_is_in_progress(health):
    health.evaluate('ops.activity.transfer_live_mbps=null;ops.workers.raiju.busy=0;RaijinHealthPanels.refreshCore()')
    card = health.locator('[data-activity-metric=transfer-live]')
    assert card.locator('.activity-primary-value').inner_text() == 'Sem amostra'
    health.evaluate('ops.workers.raiju.busy=1;RaijinHealthPanels.refreshCore()')
    assert card.get_by_role('status').is_visible()
    health.evaluate("RaijinHealthPanels.failed('operations')")
    assert card.locator('.activity-primary-value').inner_text() == 'Indisponível'
    assert not card.get_by_role('status').count()


def test_uncapped_activity_shows_real_rate_and_an_unlimited_label(health):
    health.evaluate("""document.body.insertAdjacentHTML('afterbegin','<div class="activity-toolbar"><div class="activity-actions"></div></div>')""")
    health.evaluate('''() => {
      ops.activity.transfer_limit_mbps=0;
      ops.activity.transfer_live_mbps=2500;
      return RaijinHealthPanels.refreshCore();
    }''')
    card = health.locator('#activity [data-activity-metric="transfer-live"]')
    assert '2500' in card.inner_text()
    assert not health.locator('#activity-network-limit').count()
    title = health.locator('[data-activity-metric="current-rate"] .activity-title-label')
    assert 'sem limite' in title.get_attribute('data-popup-text')
    assert 'Configurações → Operacional' in title.get_attribute('data-popup-text')
    health.evaluate("window.raijinLocale=()=> 'en-US';ops.activity.transfer_limit_mbps=850;RaijinHealthPanels.refreshCore()")
    assert '850 Mbps' in title.get_attribute('data-popup-text')
    assert 'Settings → Operational → Throughput limit' in title.get_attribute('data-popup-text')
    health.evaluate("ops.activity.transfer_limit_mbps=null;RaijinHealthPanels.refreshCore()")
    assert 'unavailable' in title.get_attribute('data-popup-text')
    assert 'sem limite' not in card.inner_text()


@pytest.mark.parametrize("locale,title,rate,stale", [
    ("pt-BR", "Tempo estimado por TB", "0,181 TB/h", "Sem amostras recentes"),
    ("en-US", "Estimated time per TB", "0.181 TB/h", "No recent samples"),
])
def test_activity_planning_card_and_metric_bounds_in_both_locales(health, locale, title, rate, stale):
    import re
    shell = Path("app/static/index.html").read_text()
    for style in re.findall(r"<style>(.*?)</style>", shell, re.S):
        health.add_style_tag(content=style)
    health.add_style_tag(path="app/static/operational-shell.css")
    health.add_style_tag(path="app/static/transfer-history.css")
    health.evaluate("""()=>document.body.insertAdjacentHTML('beforeend',
        '<div id="transfer-history-modal" hidden><div id="transfer-history-content"></div><button id="transfer-history-refresh"></button></div>')""")
    health.add_script_tag(path="app/static/transfer-history.js")
    health.add_script_tag(path="app/static/operational-shell.js")
    health.evaluate("OperationalShell.enhanceCards()")
    health.evaluate("""async locale => {
      window.raijinLocale=()=>locale;
      window.fmt=value=>new Intl.NumberFormat(locale).format(value);
      $('#activity').className='grid activity-grid';
      Object.assign(ops.activity,{transfer_live_mbps:10733.74,transfer_mbps:40403.61,transferred_per_minute:1234.4,
        transferred_per_hour:74064,restore_available_total:102142714,restore_requested_total:111401713,
        transfer_planning_rate:{status:'AVAILABLE',seconds_per_tb:19920,tb_per_hour:0.181,
          sampled_at:new Date().toISOString(),valid_until:new Date(Date.now()+300000).toISOString()}});
      await raijinRefreshOperationsPanel();
    }""", locale)
    cards = health.locator("#activity .activity-metric")
    assert cards.locator(".transfer-history-trigger").count() == 2
    assert cards.evaluate_all("nodes=>nodes.map(node=>node.dataset.activityMetric)") == [
        'cpu', 'memory', 'transfer-planning', 'current-rate', 'rate-hour', 'restores']
    estimate = health.locator('[data-activity-metric="transfer-planning"]')
    assert title in estimate.inner_text()
    assert estimate.locator(".activity-primary-value").inner_text() == "5h 32m"
    assert estimate.locator(".activity-primary-unit").inner_text() == "/TB"
    assert estimate.locator(".activity-secondary").inner_text() == rate
    help_icon = estimate.locator(".operational-card-info")
    assert estimate.get_attribute("data-card-help")
    assert help_icon.get_attribute("title") is None
    assert cards.last.locator(".activity-primary-unit").count() == 0
    for width in (1457, 1191, 1024, 691, 680, 511, 500, 385, 320):
        health.set_viewport_size({"width": width, "height": 1050})
        health.evaluate("()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(()=>resolve())))")
        assert cards.evaluate_all("""cards=>cards.every(card=>{
          const box=card.getBoundingClientRect();
          if(card.dataset.activityMetric==='rate-hour')return card.scrollWidth<=box.width;
          if(card.dataset.activityMetric==='current-rate')return [...card.querySelectorAll('.activity-primary')].every(el=>{
            const r=el.getBoundingClientRect(), icon=el.previousElementSibling.getBoundingClientRect();
            return icon.right<=r.left && Math.abs(icon.left+r.right-box.left-box.right)<3 &&
              Math.abs(icon.top+icon.bottom-r.top-r.bottom)<3;
          });
          const value=card.querySelector('.activity-primary').getBoundingClientRect();
          const top=card.querySelector('.with-help').getBoundingClientRect().bottom;
          const bottom=card.querySelector('.activity-secondary,.transfer-history-trigger')?.getBoundingClientRect().top
            ?? box.bottom-parseFloat(getComputedStyle(card).paddingBottom)-1;
          return Math.abs(value.left+value.right-box.left-box.right)<3 &&
            Math.abs(value.top+value.bottom-top-bottom)<3;
        })"""), width
        assert cards.nth(3).locator('.activity-primary .activity-hourly').inner_text().endswith(' /h')
        if width == 1457:
            assert cards.evaluate_all("""cards=>cards.slice(0,2).every(card=>
                parseFloat(getComputedStyle(card.querySelector('.activity-primary-value')).fontSize)>=42)""")
        assert cards.evaluate_all("""cards=>cards.every(card=>{
          const box=card.getBoundingClientRect();
          if(card.dataset.activityMetric==='rate-hour')return card.scrollWidth<=box.width;
          const title=document.createRange();title.selectNodeContents(card.querySelector('.activity-title-label'));
          return title.getClientRects().length===1 && box.width > 0 && card.scrollWidth <= card.clientWidth + 1 &&
            [...card.querySelectorAll('.with-help,.activity-primary,.activity-secondary')].every(el=>{
              const range=document.createRange();range.selectNodeContents(el);
              return [...range.getClientRects()].every(r=>r.left>=box.left-1 && r.right<=box.right+1 &&
                r.top>=box.top-1 && r.bottom<=box.bottom+1);
            });
        })"""), width
    health.evaluate("""async()=>{ops.activity.transfer_planning_rate.valid_until=new Date(0).toISOString();
      await raijinRefreshOperationsPanel()}""")
    assert estimate.locator(".activity-primary-value").inner_text() == "—"
    assert estimate.locator(".activity-secondary").inner_text() == stale


@pytest.mark.parametrize("locale,separator", [('pt-BR', ','), ('en-US', '.')])
def test_activity_cpu_and_memory_colors_and_one_decimal(health, locale, separator):
    for value, formatted, band in (
        (0, '0.0', 'normal'), (49.9, '49.9', 'normal'), (50, '50.0', 'elevated'),
        (69.9, '69.9', 'elevated'), (70, '70.0', 'high'), (89.9, '89.9', 'high'),
        (90, '90.0', 'critical'), (99.95, '100.0', 'critical'), (None, '—', 'unknown'),
    ):
        health.evaluate("""async ({locale,value})=>{
          window.raijinLocale=()=>locale;
          host.resources={...host.resources,cpu_percent:value,memory_percent:value};
          await RaijinHealthPanels.refreshHost();
        }""", {'locale':locale, 'value':value})
        for metric in ('cpu', 'memory'):
            card=health.locator(f'[data-activity-metric="{metric}"]')
            assert card.get_attribute('data-usage-band') == band
            assert card.locator('.activity-primary-value').inner_text() == formatted.replace('.',separator)
            assert card.locator('.activity-primary-unit').count() == (value is not None)


def test_activity_language_switch_reuses_loaded_resources(health):
    health.evaluate("RaijinHealthPanels.refreshCore()")
    calls=health.evaluate('calls.length')
    health.evaluate("""()=>{
      window.raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
    }""")
    card=health.locator('[data-activity-metric="cpu"]')
    assert card.locator('.activity-title-label').inner_text() == 'VM CPU'
    assert card.locator('.activity-primary-value').inner_text() == '20.0'
    assert health.evaluate('calls.length') == calls


def test_queue_activity_stays_global_across_project_navigation_and_failed_refresh(health):
    health.evaluate('''async()=>{
      window.scopes=[];const base=api;
      window.api=(path,options)=>{if(path==='/api/operations')scopes.push(Boolean(options.globalRead));return base(path,options)};
      await RaijinHealthPanels.refreshCore();
      const dashboard=document.createElement('div');dashboard.id='view-dashboard';dashboard.className='view active';
      document.body.append(dashboard);document.querySelector('#view-queue').classList.remove('active');
      ops={...ops,activity:{...ops.activity,transfer_live_mbps:99}};
      await RaijinHealthPanels.refreshCore();
      raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'));
      dashboard.classList.remove('active');document.querySelector('#view-queue').classList.add('active');
      RaijinHealthPanels.refreshView();
      window.api=(path,options)=>path==='/api/operations'?Promise.reject(Error('offline')):base(path,options);
      await raijinRefreshOperationsPanel();
    }''')
    assert health.evaluate('scopes') == [True, True]
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == '99'
    assert health.locator("[data-panel-read-error='#activity']").count() == 1


def test_queue_operations_freshness_is_global_and_survives_project_change(health):
    health.evaluate('''async()=>{
      ops.read_model={availability:'STALE',computed_at:'2026-12-02T12:00:00Z'};
      await RaijinHealthPanels.refreshCore();
      raijinSelectedProjectId='3';document.dispatchEvent(new Event('raijin:project-changed'));
    }''')
    notice = health.locator('[data-operations-freshness="global"]')
    assert notice.count() == 1
    assert 'desatualizados' in notice.inner_text()
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == '2'


def test_full_shell_initializes_panels_before_bootstrap_without_waiting_for_catalog(health):
    """Load the actual HTML and every asset, not extracted loader functions."""
    data = health.evaluate("({ops,host,obs})")
    data["ops"]["raijin_uptime"] = dict(seconds=90125,started_at="2026-12-26T12:00:00Z",
        requested_by="Ana Silva",requested_at="2026-12-26T11:59:13Z",cause="MANUAL",host_rebooted=False)
    names = ['raikou_shin_worker','raikou_sei_worker','raikou_ko_worker','raikou_kai_worker',
        'raikou_kei_worker','transfer_worker','postgres_container','app_container','migration_systemd',
        'postgres_backup_timer','platform_status_timer']
    data['host']['process_uptimes'] = dict(protocol=1,observed_at='2026-12-26T12:58:37Z',
        age_seconds=1,valid_for_seconds=180,boot_id='boot-test',stale=False,
        items=[dict(id=name,state='running',seconds=31536000+index*60,
            started_at='2025-12-26T12:00:00Z',basis='container' if index<8 else 'unit',
            instance='instance-'+str(index)) for index,name in enumerate(names)])
    data["ops"]["read_model"] = {"availability": "AVAILABLE", "computed_at": "2026-12-26T12:58:37Z", "version": 73}
    errors, catalog_requests, unknown, operations_requests = [], [], [], []
    operational_requests = []
    file_requests = []
    health.on("pageerror", lambda error: errors.append(str(error)))
    root = Path("app/static").resolve()
    queue = {"project_id": None, "waves": [], "continuous_lane": {
        "worker_capacity": 16, "active_items": 5, "idle_workers": 11,
        "workers": [{"slot": slot, "state": "TRANSFERRING", "source_id": 23,
                     "source_name": "Lab", "priority_band": "NORMAL", "rate_mbps": 286.33}
                    for slot in range(1, 6)],
        "copying_sources": [{"project_name": "Study", "source_name": "Lab", "files": 5}],
    }}

    def route_request(route):
        path = urlsplit(route.request.url).path
        if path in {"/api/operations", "/api/platform/status", "/api/observability",
                    "/api/transfer-queue", "/api/restore-monitor", "/api/active-operations",
                    "/api/discovery-queue", "/api/deep-audits", "/api/tasks", "/api/events",
                    "/api/operational-alerts", "/api/flight-board/availability"}:
            operational_requests.append(route.request.url)
        if path == '/api/operations':
            operations_requests.append(route.request.url)
        if path == '/api/transfer-file-history':
            file_requests.append(route.request.url)
        if path == "/":
            route.fulfill(content_type="text/html", body=(root / "index.html").read_text())
        elif path.startswith("/static/"):
            asset = (root / path.removeprefix("/static/")).resolve()
            assert asset.is_relative_to(root)
            if asset.is_file():
                route.fulfill(path=str(asset), content_type=mimetypes.guess_type(asset)[0] or "application/octet-stream")
            else:
                route.fulfill(status=404)
        elif path == "/api/sources":
            # Keep the catalog in flight for the entire assertion: cards must
            # initialize even if the user has millions of inventory entries.
            catalog_requests.append(route)
        elif path == "/api/stream/operations":
            route.fulfill(content_type="text/event-stream", body=": isolated smoke test\n\n")
        else:
            payload = {
                "/api/operations": data["ops"], "/api/platform/status": data["host"],
                "/api/observability": data["obs"],
                "/api/events": [{"id": 1, "created_at": "2026-12-28T10:11:12Z",
                                 "kind": "USER_NOTE", "message": "Salvar <private>"}],
                "/api/tasks": [],
                "/api/maintenance": {"active": False, "state": "NORMAL"},
                "/api/migration-projects": [], "/api/operational-alerts": {"items": []},
                "/api/active-operations": {"items": [], "limit_per_kind": 20},
                "/api/transfer-queue": queue,
                "/api/restore-monitor": {"project_id": None, "items": [], "page": 1, "page_size": 5,
                                         "total_pages": 1, "total_items": 0},
                "/api/discovery-queue": [], "/api/deep-audits": {"audits": [], "queue_paused": False},
                "/api/flight-board/availability": {"available": False},
                "/api/console-presence/heartbeat": {"active_consoles": 1, "sessions": []},
                "/api/activity-refresh-settings": {"enabled": True, "seconds": 30},
                "/api/transfer-rate-hour": {
                    "window_end":"2026-12-03T20:00:00Z",
                    "points":[dict(at=f"2026-12-03T19:{i:02}:00Z", files=i, mbps=None if i==58 else 150)
                              for i in range(60)]},
                "/api/transfer-file-history": {
                    "window_start": "2026-12-03T14:00:00Z", "window_end": "2026-12-03T20:00:00Z",
                    "points": [{"at": "2026-12-03T19:59:00Z", "files": 12}], "total_files": 12},
                "/api/transfer-throughput-history/current": data["ops"]["activity"],
                "/api/transfer-throughput-history": {
                    "window_start": "2026-12-03T14:00:00Z", "window_end": "2026-12-03T20:00:00Z",
                    "points": [{"at": "2026-12-03T19:59:00Z", "mbps": 150}], "gap_seconds": 60},
                "/api/settings": {}, "/api/oci/buckets": {"buckets": []},
                "/api/aws-connections": [], "/api/aws-connections/region-catalog": {"regions": []},
            }.get(path)
            if payload is None:
                unknown.append(path)
                route.fulfill(status=503, json={"detail": "Unconfigured smoke-test endpoint"})
            else:
                headers = {"X-Raijin-Read-State": "AVAILABLE", "X-Raijin-Read-Version": "73",
                           "X-Raijin-Read-Computed-At": data["ops"]["read_model"]["computed_at"]}
                route.fulfill(json=payload, headers=headers if path == '/api/operations' else {})

    health.route("http://raijin.test/**", route_request)
    health.goto("http://raijin.test/?view=dashboard", wait_until="domcontentloaded")
    health.wait_for_function("document.querySelectorAll('#health .metric').length===9")
    health.wait_for_function("document.querySelectorAll('#services .service').length===9")
    assert health.locator("#health").inner_text().find("5") >= 0
    assert health.locator("#services .worker-primary-value").last.inner_text() == "5"
    assert health.locator("#workers-status").count() == 0
    assert health.locator("#health [data-status-metric]").count() == 9
    uptime=health.locator('#health [data-status-metric="uptime"]')
    assert '1d 1h 2m' in uptime.inner_text() and '2m 5s' not in uptime.inner_text()
    assert uptime.locator('[data-process-uptime]').count() == 11
    assert '1y 0d 0h 0m' in uptime.locator('[data-process-uptime="raikou_shin_worker"]').inner_text()
    for width in (1467, 1101, 1024, 768, 430, 320):
        health.set_viewport_size(dict(width=width,height=1050))
        health.evaluate('()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
        assert uptime.evaluate('''card=>card.scrollWidth<=card.clientWidth+1 &&
          [...card.querySelectorAll('.status-uptime-time')].every(node=>{
            const outer=card.getBoundingClientRect(),inner=node.getBoundingClientRect();
            return inner.left>=outer.left && inner.right<=outer.right;
          })''')
        if width == 1467:
            assert uptime.evaluate('''card=>Math.abs(card.getBoundingClientRect().bottom-
              document.querySelector('#health [data-status-metric="memory"]').getBoundingClientRect().bottom)<2''')
    health.set_viewport_size(dict(width=1467,height=1050))
    assert 'Aplicação web' in uptime.locator('[data-process-uptime="app_container"]').inner_text()
    assert 'Tempo ativo da unidade systemd' in uptime.locator('[data-process-uptime="platform_status_timer"] .status-uptime-label').get_attribute('data-popup-text')
    health.locator('#health').screenshot(path='.pytest_cache/uptime-pt-BR.png')
    assert 'Reinício manual' not in uptime.inner_text()
    uptime.locator('[data-process-uptime="app_container"] .status-uptime-label').hover()
    tooltip = health.locator('#raijin-context-tooltip')
    assert 'Reinício manual' in tooltip.inner_text() and 'Ana Silva' in tooltip.inner_text()
    uptime.locator('[data-process-uptime="transfer_worker"] .status-uptime-label').focus()
    assert 'Ana Silva' not in tooltip.inner_text() and 'não registrado' in tooltip.inner_text()
    uptime.locator('.operational-card-info').hover(timeout=5000)
    assert 'Solicitado por Ana Silva' in health.locator('.operational-card-tooltip').inner_text()
    consoles=health.locator('#health [data-status-metric="consoles"] .operational-card-info')
    consoles.focus()
    assert 'últimos 2 min' in health.locator('.operational-card-tooltip').inner_text()
    before_language = list(operational_requests)
    health.evaluate("""async()=>{
      apiReadCache.clear();await setLanguage('en');
      await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
    }""")
    assert operational_requests == before_language
    assert 'Web application' in uptime.locator('[data-process-uptime="app_container"]').inner_text()
    assert 'Active time of the systemd unit' in uptime.locator('[data-process-uptime="platform_status_timer"] .status-uptime-label').get_attribute('data-popup-text')
    consoles.focus()
    assert consoles.get_attribute('aria-label') == 'About Active consoles'
    assert 'last 2 minutes' in health.locator('.operational-card-tooltip').inner_text()
    uptime.locator('.operational-card-info').focus(timeout=5000)
    assert 'Requested by Ana Silva' in health.locator('.operational-card-tooltip').inner_text()
    before_language = list(operational_requests)
    health.evaluate("""async()=>{
      apiReadCache.clear();await setLanguage('pt');
      await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
    }""")
    assert operational_requests == before_language
    assert consoles.get_attribute('aria-label') == 'Sobre Consoles ativas'
    for key,value in [('projects','4'),('cpu','20'),('memory','50')]:
        assert health.locator(f'#health [data-status-metric="{key}"] .platform-health-number').inner_text() == value
    assert operations_requests and all('project_id=' not in url for url in operations_requests)
    assert health.locator('#observability button[onclick*="disk_space"]').count() == 0
    status = health.locator('#view-dashboard h2 [data-operations-freshness]')
    assert status.inner_text() == 'i'
    assert 'Versão 73' in status.get_attribute('data-popup-text')
    health.evaluate("showView('queue',{load:false})")
    health.wait_for_function("document.querySelector('#activity [data-activity-metric=transfer-live] .transfer-history-trigger')")
    health.set_viewport_size({"width": 1458, "height": 900})
    health.wait_for_function("""() => document.querySelector('#activity-auto-refresh').checked &&
        document.querySelector('#activity-refresh-seconds').selectedOptions[0]?.textContent === '30s'""")
    assert health.locator('.activity-toolbar').evaluate("""toolbar=>{
      const center=el=>el.getBoundingClientRect().y+el.getBoundingClientRect().height/2;
      return [...toolbar.querySelectorAll('h2,.activity-auto-refresh-toggle,.field span,select,button.secondary')]
        .every(el=>Math.abs(center(el)-center(toolbar))<4) &&
        toolbar.querySelector('select').offsetWidth<90 &&
        toolbar.getBoundingClientRect().top >= document.querySelector('.app-banner').getBoundingClientRect().bottom;
    }""")
    info = health.locator('#view-queue h2 [data-operations-freshness]')
    assert info.inner_text() == 'i'
    assert health.locator('#projection-info-operations').count() == 0
    assert 'Versão 73' not in health.locator('#view-queue').inner_text()
    info.hover()
    popup = health.locator('#raijin-context-tooltip')
    assert popup.is_visible() and 'Versão 73' in popup.inner_text()
    health.keyboard.press('Escape')
    info.focus()
    assert popup.is_visible() and info.get_attribute('aria-describedby') == 'raijin-context-tooltip'
    health.keyboard.press('Escape')
    trigger = health.locator('#activity [data-activity-metric="transfer-live"] .transfer-history-trigger')
    assert trigger.count() == 1
    assert health.locator('#activity [data-activity-metric="transfer-files"] .transfer-history-trigger').count() == 1
    rate_footer = trigger.bounding_box()
    rate_card = trigger.locator('..').bounding_box()
    assert rate_footer['width'] < rate_card['width']
    for kind, series in [('rate', 'net'), ('files', 'files')]:
        icon = health.locator(f'.rate-row[data-history={kind}] button svg')
        assert icon.is_visible()
        assert icon.evaluate('(el)=>getComputedStyle(el).stroke') == health.locator(
            f'#activity .hour-{series}').first.evaluate('(el)=>getComputedStyle(el).color')
    plot = health.locator('#activity .hour-plot')
    cursor = plot.locator('line').last
    files = health.locator('#activity .hour-files b')
    assert files.inner_text() == '59'
    assert cursor.get_attribute('visibility') == 'hidden'
    plot.hover(position={'x': 1, 'y': 40})
    assert files.inner_text() == '0'
    assert cursor.get_attribute('visibility') == 'visible'
    assert plot.locator('.hour-reading').bounding_box()['width'] == 1
    health.mouse.move(1, 1)
    assert files.inner_text() == '59'
    assert cursor.get_attribute('visibility') == 'hidden'
    plot.focus()
    assert '150 Mbps' in plot.inner_text()
    health.keyboard.press('ArrowLeft')
    assert 'Sem amostra' in plot.inner_text()
    assert plot.locator('path').count() == 2
    trigger.click(position={'x':rate_footer['width'] - 5, 'y':rate_footer['height'] / 2})
    health.locator('#transfer-history-modal .transfer-history-chart').wait_for(state='attached')
    assert '150 Mbps' in health.locator('#transfer-history-content').inner_text()
    health.keyboard.press('Escape')
    assert health.locator('#transfer-history-modal').is_hidden()
    trigger.focus()
    data['ops']['activity']['transfer_live_mbps'] = 9
    health.evaluate('''async()=>{apiReadCache.clear();await raijinRefreshOperationsPanel()}''')
    assert trigger.count() == 1 and trigger.evaluate('(el)=>document.activeElement===el')
    assert 'project_id=' not in operations_requests[-1]
    health.evaluate('''()=>{showView('migrations',{load:false});raijinSelectedProjectId='99';
      document.dispatchEvent(new Event('raijin:project-changed'));showView('queue',{load:false})}''')
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == '9'
    assert not file_requests
    files = health.locator('#activity [data-activity-metric="transfer-files"] .transfer-history-trigger')
    files_footer = files.bounding_box()
    files_card = files.locator('..').bounding_box()
    assert files_footer['width'] < files_card['width']
    assert files_footer['y'] < rate_footer['y']
    files.click(position={'x':files_footer['width'] - 5, 'y':files_footer['height'] / 2})
    health.locator('#transfer-history-modal .transfer-history-chart').wait_for(state='attached')
    assert '12 arquivos' in health.locator('#transfer-history-content').inner_text()
    assert len(file_requests) == 1 and 'project_id=' not in file_requests[0]
    health.keyboard.press('Escape')
    assert files.evaluate('(el)=>document.activeElement===el')
    trigger.click()
    health.locator('#transfer-history-modal .transfer-history-chart').wait_for(state='attached')
    health.keyboard.press('Escape')
    health.evaluate("queue=>renderTransferQueue(queue,{refreshMonitor:false})", queue)
    health.evaluate("loadDaily()")
    for language, label, controls, summary, speed in [
        ('en', 'VM CPU', ['Refresh now', 'Auto refresh', 'Interval'], 'Active sources', '286.33 Mbps'),
        ('pt', 'CPU da VM', ['Atualizar agora', 'Atualização automática', 'Intervalo'], 'Origens em cópia', '286,33 Mbps'),
    ]:
        before_language = list(operational_requests)
        health.evaluate("""async language => {
          apiReadCache.clear();await setLanguage(language);
          await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
        }""", language)
        assert operational_requests == before_language
        assert health.locator("#daily-events [data-daily-literal]").last.text_content() == "Salvar <private>"
        assert health.evaluate("new Date('2026-12-28T10:11:12Z').toLocaleString(raijinLocale())") in health.locator(
            "#daily-events"
        ).text_content()
        assert health.locator('#activity .activity-metric').count() == 6
        assert health.locator('#activity .activity-title-label').first.inner_text() == label
        assert files.get_attribute('aria-label').startswith('Files' if language=='en' else 'Arquivos')
        assert trigger.get_attribute('aria-label').startswith('Network' if language=='en' else 'Rede')
        lane = health.locator('.raikou-shin-domain .raiju-progress')
        assert lane.locator('.raiju-sources h5').inner_text() == summary
        assert lane.locator('.copying').count() == 5 and lane.locator('.idle').count() == 11
        assert lane.locator('.copying .raiju-stat').last.inner_text() == speed
        actions = health.locator('.activity-actions')
        assert actions.locator('button.secondary,.activity-auto-refresh-label,.field span').all_inner_texts() == controls
        assert actions.locator('select').input_value() == '30'
        assert actions.locator('input').is_checked()
        assert actions.evaluate("""el=>[...el.children].every(child=>
            Math.abs(child.getBoundingClientRect().top-el.getBoundingClientRect().top)<2 &&
            child.getBoundingClientRect().right<=el.getBoundingClientRect().right+1)""")
        assert health.locator('#activity .transfer-history-trigger').count() == 2
    assert len(catalog_requests) == 1
    assert not errors
    assert not unknown
    for pending in catalog_requests:
        pending.abort()


def test_language_change_reformats_alerts_without_overwriting_newer_ticker_or_counting_a_sample(health):
    health.evaluate("""async()=>{
      ops.tasks.ACTIONABLE_FAILED=1;
      obs.tasks.stale_leases=2;
      host.last_postgres_backup=null;
      await RaijinHealthPanels.refreshCore();
      RaijinHealthPanels.acceptObservation(obs);
      window.updateOperationalMessages=()=>calls.push('replaced ticker');
    }""")
    calls = health.evaluate('calls.length')
    for locale,failed,stale in [('en-US','1 failed task requires operator action.','2 tasks have expired leases'),
                                ('pt-BR','1 tarefa com falha requer ação','2 tarefas têm leases expirados')]:
        health.evaluate("""locale=>{
          window.raijinLocale=()=>locale;
          document.dispatchEvent(new Event('raijin:language-changed'));
        }""",locale)
        assert failed in health.locator('[data-alert-key="actionable-failed"]').inner_text()
        assert stale in health.locator('[data-alert-key="stale-leases"]').inner_text()
        assert not health.locator('[data-alert-key="missing-backup"]').count()
        assert health.evaluate('calls.length') == calls


def test_backup_alert_counts_host_samples_and_footer_is_kept_current(health):
    health.evaluate("""() => {
      window.footerReads=[];window.updateOperationalMessages=(...data)=>footerReads.push(data);
      host.last_postgres_backup=null;
      return RaijinHealthPanels.refreshCore();
    }""")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 0
    health.evaluate("ops.objects++;RaijinHealthPanels.refreshCore()")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 0
    health.evaluate("host.age_seconds++;RaijinHealthPanels.refreshHost()")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 0
    health.evaluate("host.generated_at='2026-12-02T12:01:00Z';RaijinHealthPanels.refreshHost()")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 1
    assert health.evaluate("footerReads.at(-1)[0].objects") == 6
    health.evaluate("host.generated_at='2026-12-02T12:02:00Z';host.last_postgres_backup={};RaijinHealthPanels.refreshHost()")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 0
    health.evaluate("host.generated_at='2026-12-02T12:03:00Z';host.last_postgres_backup=null;RaijinHealthPanels.refreshHost()")
    assert health.locator('[data-alert-key="missing-backup"]').count() == 0


def test_footer_reports_known_failures_without_waiting_for_host_or_faking_a_stopped_service(health):
    shell = Path('app/static/index.html').read_text()
    function = shell[shell.index('let relocalizingTicker='):shell.index('async function refreshOperationalMessages()')]
    health.evaluate('window.setOperationalMessages=messages=>{window.footerMessages=messages}')
    health.add_script_tag(content=function)
    health.evaluate("ops.tasks.ACTIONABLE_FAILED=2;RaijinHealthPanels.acceptOperations(ops,'global')")
    assert len(health.evaluate('footerMessages')) == 1
    assert '2 tarefas com falha' in health.evaluate('footerMessages[0]')
    health.evaluate("ops.tasks.ACTIONABLE_FAILED=0;host.services.transfer_worker='activating';updateOperationalMessages(ops,host,obs)")
    assert health.evaluate('footerMessages') == []
    health.evaluate("host.services.postgres_container='inactive';updateOperationalMessages(ops,host,obs)")
    assert len(health.evaluate('footerMessages')) == 1
    assert 'postgres_container' in health.evaluate('footerMessages[0]')
    assert 'transfer_worker' not in health.evaluate('footerMessages[0]')
    health.evaluate('updateOperationalMessages(ops,{available:false},obs)')
    assert 'indisponível' in health.evaluate('footerMessages[0]')


@pytest.fixture
def health(page):
    page.evaluate("""() => {
      $('#test-panel').id='health';
      for(const id of ['activity','status-backups','services','observability','daily-queue','daily-events','alerts','active-transfers']) {
        const node=document.createElement('div');node.id=id;node.textContent='Preparing';$('#view-queue').append(node);
      }
      window.fmt=value=>String(value);window.bytes=value=>`${Math.round(Number(value)/1024)} KiB`;
      window.duration=value=>`${value}s`;window.escape=value=>String(value??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;');
      window.serviceLabel=name=>name;window.serviceHelp=name=>`Help ${name}`;window.serviceClass=state=>state==='active'?'good':'bad';
      window.raikouServiceTag=name=>`<span class="service-role-tag">${name}</span>`;
      window.backupHeadroomAlert=platform=>platform?.risk||null;
      window.renderTopAlerts=rows=>$('#alerts').innerHTML=rows.map(([key,tone,message])=>`<p data-alert-key="${key}">${message}</p>`).join('');
      window.renderConsolePresence=()=>{};
      window.renderPlatformHealthMetrics=data=>$('#health').innerHTML=`<button id="health-value">${data.objects}</button>`;
      window.renderObservability=data=>$('#observability').innerHTML=`<button>${data.tasks.failed}</button>`;
      window.ops={time:'first',projects:4,sources:1,objects:5,bytes:1024,disk:{free:2**40},console_presence:{active_consoles:1},
        tasks:{READY:0,RUNNING:0,ACTIONABLE_FAILED:0},activity:{transfer_live_window_seconds:15,transfer_live_mbps:2,transfer_mbps:1,
          transferred_per_minute:2,transferred_per_hour:120,restore_available_total:1,restore_requested_total:2,transfer_limit_mbps:50},
        workers:{raiju:{active:5,busy:2},raikou:{roles:{restore:{busy:1},discovery:{busy:0},audit:{busy:0}}}}};
      window.host={available:true,generated_at:'2026-12-02T12:00:00Z',age_seconds:1,
        services:Object.fromEntries(['raikou_shin_worker','raikou_sei_worker','raikou_ko_worker','raikou_kai_worker',
          'transfer_worker','postgres_container','app_container','postgres_backup_timer','platform_status_timer'].map(name=>[name,'active'])),
        resources:{cpu_percent:20,cpu_count:16,memory_total_bytes:1024,memory_used_bytes:512,memory_percent:50},
        last_postgres_backup:{modified_at:'2026-12-02T11:00:00Z',size_bytes:1000},
        postgres_backup_inventory:{items:[{name:'backup-one',reason:'daily',modified_at:'2026-12-02T11:00:00Z',size_bytes:1000,format_ok:true}],count:1,total_bytes:1000,update_count:0}};
      window.obs={tasks:{failed:0,retrying:0,repeated_failures:0,stale_leases:0},
        transfers:{active_multipart_checkpoints:0,stalled:0},events:{failures_last_24h:0},
        planning:{restore_submission_deadline_missed:0},restore_expiry:{at_risk:0,waves:[]},disk:{free_bytes:2**40,used_percent:20}};
      window.api=async path=>{calls.push(path);if(path==='/api/operations')return ops;if(path==='/api/platform/status')return host;
        if(path==='/api/observability')return obs;if(path.startsWith('/api/tasks')||path.startsWith('/api/events'))return [];throw Error('unexpected '+path)};
      for(const name of ['loadTransferQueuePanel','loadDeepAuditPanel','refreshActiveOperations','loadDiscoveryQueue'])window[name]=async()=>true;
    }""")
    shell = Path("app/static/index.html").read_text()
    worker = "function workerState("+shell.split("function workerState(", 1)[1].split("function renderWorkerStatus(", 1)[0]
    compact = "function renderCompactWorkerStatus("+shell.split("function renderCompactWorkerStatus(", 1)[1].split("\n", 1)[0]
    backup = "function postgresBackupInventoryMarkup("+shell.split("function postgresBackupInventoryMarkup(", 1)[1].split("\nfunction money(", 1)[0]
    page.add_script_tag(content=worker+compact+backup)
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate(r"""catalogs=>{
      window.t=(key,values={})=>(catalogs[raijinLocale()][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
    }""",catalogs)
    page.add_style_tag(content="#services .table-wrap{width:100px;overflow:auto}#services table{width:1000px}")
    page.add_style_tag(path="app/static/list-pagination.css")
    for name in ("console-panel-reads.js", "console-host-signals.js", "list-pagination.js", "console-health-panels.js", "console-operations-panel.js", "console-observability-panel.js"):
        script(page, name)
    return page


def test_domain_cards_do_not_wait_for_slow_host(health):
    health.evaluate("""() => {
      const base=api;window.api=(path,options)=>path==='/api/platform/status'?new Promise(resolve=>window.finishHost=resolve):base(path,options);
      window.pending=RaijinHealthPanels.refreshCore();
    }""")
    health.wait_for_function("$('#activity .activity-primary-value') && $('#observability button')")
    assert health.locator('#activity [role=status]').all_text_contents() == ['Carregando…'] * 2
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == "2"
    health.evaluate("finishHost(host);pending")
    assert health.locator("#services .service").count() == 9
    assert health.locator("#activity .activity-primary-value").nth(0).inner_text() == "20,0"
    assert health.locator("#services .worker-primary-value").last.inner_text() == "5"


def test_host_stamp_keeps_only_stale_warning_and_backup_date_visible(health):
    health.evaluate("""() => {
      document.querySelector('#view-queue').id='view-dashboard';
      host.last_postgres_backup={storage:'OCI',modified_at:'2026-12-01T10:00:00Z',size_bytes:100};
      return RaijinHealthPanels.refreshHost();
    }""")
    services = health.locator('#services')
    stamp = services.locator('h3 [data-freshness]')
    expected = health.evaluate("new Date(host.generated_at).toLocaleString('pt-BR')")
    backup = health.evaluate("new Date(host.last_postgres_backup.modified_at).toLocaleString('pt-BR')")
    assert stamp.get_attribute('data-popup-text') == f'Estado do host gerado em {expected}'
    assert expected not in services.inner_text() and backup in services.inner_text()
    health.evaluate("""() => {window.raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'))}""")
    assert 'Host status generated at' in stamp.get_attribute('aria-label')
    health.evaluate("host.stale=true;RaijinHealthPanels.refreshHost()")
    assert 'Host status is stale' in stamp.inner_text()
    assert stamp.get_attribute('data-popup-text') is None
    health.evaluate("host.stale=false;RaijinHealthPanels.refreshHost()")
    assert stamp.inner_text() == 'i'


def test_service_cards_share_size_and_show_host_health_not_occupancy(health):
    from test_copy_retry_browser import production_styles
    health.add_style_tag(content=production_styles(Path('app/static/index.html').read_text()))
    health.evaluate("""() => {
      document.body.style.margin='0';document.body.style.padding='0';
      host.services.raikou_sei_worker='RUNNING';
      host.services.raikou_ko_worker='failed';
      host.services.raikou_kai_worker='activating';
      return RaijinHealthPanels.refreshCore();
    }""")
    running=health.get_by_role('group',name='raikou_sei_worker: Ativo')
    assert running.evaluate("node=>node.classList.contains('good')")
    assert 'RUNNING' not in running.inner_text()
    assert 'Ocupados: 1' in running.inner_text()
    assert health.get_by_role('group',name='raikou_shin_worker: Ativo').evaluate("node=>node.classList.contains('good')")
    assert health.get_by_role('group',name='raikou_ko_worker: Inativo').evaluate("node=>node.classList.contains('bad')")
    assert health.get_by_role('group',name='raikou_kai_worker: Estado não confirmado').evaluate("node=>node.classList.contains('unknown')")
    for width in (1440, 600):
        health.set_viewport_size({'width':width,'height':840})
        sizes=health.locator('#services .service').evaluate_all(
            'cards=>cards.map(card=>[card.offsetWidth,card.offsetHeight])')
        assert len({tuple(size) for size in sizes}) == 1
    health.evaluate("raijinLocale=()=> 'en-US';RaijinHealthPanels.refreshCore()")
    assert health.get_by_role('group',name='raikou_sei_worker: Active').count()==1


def test_host_and_cpu_do_not_wait_for_slow_domain_and_unknown_is_not_zero(health):
    health.evaluate("""() => {
      const base=api;window.api=(path,options)=>path==='/api/operations'?new Promise(resolve=>window.finishOps=resolve):base(path,options);
      window.pending=RaijinHealthPanels.refreshCore();
    }""")
    health.wait_for_function("$('#services .service')!==null")
    assert health.locator("#activity .activity-primary-value").nth(0).inner_text() == "20,0"
    assert health.locator('#activity [role=status]').all_text_contents() == ['Carregando…'] * 4
    assert health.locator("#services .worker-primary-value").last.inner_text() == "—"
    assert health.locator("#postgres-backup-inventory").count() == 1
    health.evaluate("finishOps(ops);pending")
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == "2"


def test_noop_preserves_dom_and_only_changed_activity_repaints(health):
    health.evaluate("RaijinHealthPanels.refreshCore()")
    health.evaluate("$('#services .service').dataset.keep='yes';ops.activity.transfer_live_mbps=9;raijinRefreshOperationsPanel()")
    assert health.locator("#services .service[data-keep=yes]").count() == 1
    assert health.locator('#activity [data-activity-metric="transfer-live"] .activity-primary-value').inner_text() == "9"
    health.evaluate("$('#postgres-backup-page').focus();$('#services .service').dataset.keep='yes';host.age_seconds=2;RaijinHealthPanels.refreshHost()")
    assert health.locator("#services .service[data-keep=yes]").count() == 1
    health.evaluate("host.generated_at='2026-12-02T12:01:00Z';RaijinHealthPanels.refreshHost()")
    assert health.locator("#postgres-backup-inventory table").is_visible()
    assert health.locator("#postgres-backup-page:focus").count() == 1
    assert "backup-one" in health.locator("#postgres-backup-inventory").inner_text()


def test_backup_inventory_language_switch_keeps_page_and_distinguishes_unknown_values(health):
    health.evaluate("""() => {
      document.body.insertAdjacentHTML('beforeend','<div id="view-dashboard" class="view active"></div>');
      const inventory=host.postgres_backup_inventory;
      inventory.items=Array.from({length:10},()=>inventory.items[0]);
      inventory.items.push({name:'Fechar',reason:'daily',modified_at:'invalid',size_bytes:null},
        {name:'empty.dump',reason:'update',size_bytes:0,format_ok:false});
      inventory.headroom={state:'WARNING',database_size_bytes:0};
      inventory.truncated=true;
      inventory.total_bytes=null;
      inventory.count=12;
      return RaijinHealthPanels.refreshHost();
    }""")
    health.locator('#postgres-backup-last').click()
    count = health.evaluate('calls.length')
    section = health.locator('#postgres-backup-inventory')
    for locale, unknown, invalid, daily, margin, warning in [
            ('en-US', 'Unavailable', 'Invalid format', 'Daily', 'headroom: low', 'does not prove recoverability'),
            ('pt-BR', 'Indisponível', 'Formato inválido', 'Diário', 'backup: baixa', 'não comprova restaurabilidade')]:
        health.evaluate("""locale=>{
          window.raijinLocale=()=>locale;
          document.dispatchEvent(new Event('raijin:language-changed'));
        }""", locale)
        assert section.locator('tbody tr').first.locator('td').all_text_contents() == ['Fechar', daily, '—', '—', unknown]
        assert section.locator('tbody tr').last.locator('td').all_text_contents()[-2:] == ['0 KiB', invalid]
        assert warning in section.inner_text() and margin in section.inner_text()
        assert '12 · —' in section.inner_text()
        assert health.locator('#postgres-backup-page').inner_text() == '2/2'
        assert health.evaluate('calls.length') == count


def test_backup_pagination_preserves_page_without_network(health):
    health.add_style_tag(content='#postgres-backup-list tbody tr{height:48px}')
    health.evaluate("""() => {
      const inventory = host.postgres_backup_inventory;
      inventory.items = Array.from({length:23}, (_,i) => ({...inventory.items[0],name:'backup-'+i}));
      inventory.count = 23;
      return RaijinHealthPanels.refreshHost();
    }""")
    table = health.locator('#postgres-backup-inventory table')
    viewport = health.locator('#postgres-backup-list')
    height = viewport.bounding_box()['height']
    assert table.is_visible() and table.locator('tbody tr').count() == 10
    assert height >= 480
    assert viewport.evaluate('node=>node.scrollHeight<=node.clientHeight')
    count = health.evaluate('calls.length')
    health.locator('#postgres-backup-next').click()
    assert health.locator('#postgres-backup-page').inner_text() == '2/3'
    assert 'backup-10' in table.inner_text()
    assert health.evaluate('calls.length') == count
    health.evaluate("host.generated_at='2026-12-02T12:01:00Z';RaijinHealthPanels.refreshHost()")
    assert health.locator('#postgres-backup-page').inner_text() == '2/3'
    health.locator('#postgres-backup-last').click()
    assert table.locator('tbody tr').count() == 3
    assert health.locator('#postgres-backup-next').is_disabled()
    assert viewport.bounding_box()['height'] < height
    assert viewport.evaluate('node=>node.scrollHeight<=node.clientHeight')
    health.locator('#postgres-backup-first').click()
    assert table.locator('tbody tr').count() == 10
    health.locator('#postgres-backup-last').click()
    health.evaluate("host.postgres_backup_inventory.items.length=7;RaijinHealthPanels.refreshHost()")
    assert health.locator('#postgres-backup-page').inner_text() == '1/1'
    assert table.locator('tbody tr').count() == 7
    assert viewport.bounding_box()['height'] < height
    assert viewport.evaluate('node=>node.scrollHeight<=node.clientHeight')


def test_project_change_preserves_in_flight_global_status_reads(health):
    health.evaluate("$('#view-queue').classList.remove('active');document.body.insertAdjacentHTML('beforeend','<div id=\"view-dashboard\" class=\"view active\"></div>')")
    health.evaluate("RaijinHealthPanels.refreshCore()")
    health.evaluate("""() => {
      window.opsFinishes=[];window.opsSignals=[];window.hostSignals=[];
      const base=api;window.api=(path,options)=>path==='/api/operations'?new Promise(resolve=>{opsFinishes.push(resolve);opsSignals.push(options.signal)}):
        path==='/api/platform/status'?new Promise(resolve=>{window.finishHost=resolve;hostSignals.push(options.signal)}):base(path,options);
      window.oldRead=RaijinHealthPanels.refreshCore();
    }""")
    health.wait_for_function("opsFinishes.length===1 && hostSignals.length===1")
    health.evaluate("() => {raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));window.newRead=RaijinHealthPanels.refreshCore()}")
    assert health.evaluate("opsFinishes.length===1 && !opsSignals[0].aborted && !hostSignals[0].aborted && hostSignals.length===1")
    health.evaluate("opsFinishes[0]({...ops,objects:3});finishHost(host);Promise.all([oldRead,newRead])")
    assert health.locator("#health").inner_text() == "3"
    assert health.locator("#activity .activity-primary-value").nth(0).inner_text() == "20,0"


def test_failed_global_status_read_keeps_metrics_across_project_changes(health):
    health.evaluate("$('#view-queue').classList.remove('active');document.body.insertAdjacentHTML('beforeend','<div id=\"view-dashboard\" class=\"view active\"></div>')")
    health.evaluate("RaijinHealthPanels.refreshCore()")
    health.evaluate("""() => {
      window.originalApi=api;raijinSelectedProjectId='3';document.dispatchEvent(new CustomEvent('raijin:project-changed'));
      window.api=async path=>{if(path==='/api/operations')throw Error('timeout');return originalApi(path)};
      return RaijinHealthPanels.refreshCore();
    }""")
    assert health.locator("#health").inner_text() == "5"
    health.evaluate("raijinSelectedProjectId='2';document.dispatchEvent(new CustomEvent('raijin:project-changed'));api=originalApi;RaijinHealthPanels.refreshCore()")
    assert health.locator("#health-value").inner_text() == "5"


def test_failures_keep_previous_data_and_single_notices_with_backoff(health):
    health.evaluate("$('#view-queue').classList.remove('active');document.body.insertAdjacentHTML('beforeend','<div id=\"view-dashboard\" class=\"view active\"></div>')")
    health.evaluate("RaijinHealthPanels.refreshCore()")
    health.evaluate("api=async path=>{calls.push(path);throw Error('timeout')};RaijinHealthPanels.refreshCore()")
    health.evaluate("window.before=calls.length;RaijinHealthPanels.refreshCore({background:true})")
    health.evaluate("RaijinHealthPanels.refreshCore({background:true})")
    assert health.evaluate("calls.length===before")
    assert health.locator("[data-panel-read-error]").count() == 3
    assert health.locator("#health-value").inner_text() == "5"
    assert health.locator("#services .service").count() == 9
    assert health.locator("[data-alert-key=platform-unavailable]").count() == 1


def test_initial_health_does_not_wait_for_source_catalog(health):
    health.evaluate("$('#view-queue').classList.remove('active');document.body.insertAdjacentHTML('beforeend','<div id=\"view-dashboard\" class=\"view active\"></div>')")
    shell = Path("app/static/index.html").read_text()
    block = "async function refreshAll("+shell.split("async function refreshAll(", 1)[1].split("\nlet activityRefreshTimer", 1)[0]
    health.add_script_tag(content=block)
    health.evaluate("""() => {
      window.loadRuntime=async()=>{};window.loadSources=()=>new Promise(resolve=>window.finishCatalog=resolve);
      for(const name of ['loadSettings','loadOciBuckets','loadAwsConnections','selectSource','loadTasks','loadEvents'])window[name]=async()=>{};
      window.loadHealth=options=>RaijinHealthPanels.refresh(options);window.loadDaily=options=>RaijinHealthPanels.refreshDaily(options);
      const select=document.createElement('select');select.id='source-select';document.body.append(select);
      window.pending=refreshAll();
    }""")
    health.wait_for_function("$('#health-value')?.textContent==='5' && typeof finishCatalog==='function'")
    health.evaluate("finishCatalog();pending")


def test_initial_source_and_tasks_do_not_wait_for_settings_or_history(page):
    shell = Path('app/static/index.html').read_text()
    block = 'async function refreshAll(' + shell.split('async function refreshAll(', 1)[1].split('\nlet activityRefreshTimer', 1)[0]
    page.set_content('<section id="view-migrations" class="view active"><select id="source-select"><option value="1">source</option></select></section>')
    page.evaluate('''() => {
      window.$=s=>document.querySelector(s);window.selectedSource='1';window.calls=[];
      window.loadRuntime=async()=>{};window.sources=[];window.sourceListState='loading';window.sourceListRetryTimer=null;
      window.api=async()=>{calls.push('sources');return [{id:1,name:'Source'}]};
      window.sourceCatalogRevision=0;window.readSourceCatalog=async()=>({items:await api('/api/sources?compact=true'),revision:sourceCatalogRevision});
      window.renderS3BucketOptions=()=>{};window.renderSourceCombobox=()=>{};
      window.projectScopedSources=()=>sources;window.escape=String;window.syncSourceDependentControls=()=>{};
      window.loadSummary=async()=>{calls.push('summary')};window.updateDiscoveryAction=()=>{};
      window.loadWaves=()=>{calls.push('waves');return new Promise(resolve=>window.finishHistory=resolve)};
      window.loadSettings=()=>new Promise(resolve=>window.finishSettings=resolve);
      window.loadOciBuckets=async()=>{};window.loadAwsConnections=async()=>{};
      window.selectSource=()=>{calls.push('source');return new Promise(resolve=>window.finishHistory=resolve)};
      window.loadTasks=async()=>{calls.push('tasks')};window.loadEvents=async()=>{calls.push('events')};
      window.loadHealth=async()=>{};window.loadDaily=async()=>{};
    }''')
    page.add_script_tag(content='\n'.join(next(line for line in shell.splitlines() if line.startswith('async function '+name+'('))
                                          for name in ('applyProjectSourceContext','loadSources')))
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('const loadSourcesBase=')))
    page.add_script_tag(content=next(line for line in shell.splitlines() if line.startswith('const loadSourcesBeforeRediscovery=')))
    page.add_script_tag(content=block)
    page.evaluate('() => { window.pending=refreshAll(); }')
    page.wait_for_function("calls.includes('waves') && calls.includes('tasks')")
    calls = page.evaluate('calls')
    assert calls.count('tasks') == 1 and calls.count('events') == 1
    assert calls.count('sources') == 1 and calls.count('source') == 0
    assert calls.count('summary') == calls.count('waves') == 1
    assert calls.index('sources') < calls.index('waves')
    page.evaluate('''() => { finishHistory();finishSettings();return pending }''')
    page.evaluate("""async()=>{
      $('#view-migrations').classList.remove('active');
      await applyProjectSourceContext({loadSelected:true});
    }""")
    assert page.evaluate('calls')==calls
    page.evaluate("""()=>{
      sources=[];window.removed=applyProjectSourceContext({loadSelected:true});
    }""")
    page.wait_for_function("calls.includes('source')")
    assert page.evaluate("selectedSource")==''
    page.evaluate("finishHistory();removed")


def test_unavailable_host_with_null_resources_displays_unknown_workers(health):
    health.evaluate("host={...host,available:false,resources:{cpu_percent:null}};RaijinHealthPanels.refreshCore()")
    assert health.locator("#activity .activity-primary-value").nth(0).inner_text() == "—"
    assert health.locator("#services .worker-primary-value").count() == 0
    assert "indisponível" in health.locator("#services").inner_text()


def test_kei_is_named_and_ordered_without_inventing_busy_statistics(health):
    shell=Path('app/static/index.html').read_text()
    functions='\n'.join(next(line for line in shell.splitlines() if line.startswith('function '+name+'('))
        for name in ('serviceLabel','serviceHelp','raikouServiceTag'))
    health.add_script_tag(content=functions)
    health.evaluate("host.services.raikou_kei_worker='running';RaijinHealthPanels.refreshCore()")
    assert health.locator('#services .service').count()==10
    service=health.locator('#services .service').filter(has_text='Raikō::Kei')
    assert service.count()==1 and 'Estatísticas' in service.inner_text()
    assert service.locator('.raikou-kei').count()==1
    row=health.evaluate("workerState(ops,host).find(row=>row.service==='raikou_kei_worker')")
    assert row['name']=='Raikō::Kei'
    assert row['active']==1 and row['busy'] is None and row['idle'] is None
    health.evaluate("host.services.raikou_kei_worker='stopped';RaijinHealthPanels.refreshHost()")
    assert health.evaluate("workerState(ops,host).find(row=>row.service==='raikou_kei_worker').active")==0


def test_malformed_host_snapshot_keeps_last_complete_services_and_backup_inventory(health):
    health.evaluate("RaijinHealthPanels.refreshCore()")
    health.evaluate("host={available:true,services:[],resources:{cpu_percent:0}};RaijinHealthPanels.refreshHost()")
    assert health.locator("#services .service").count() == 9
    assert health.locator("#postgres-backup-inventory").count() == 1
    assert health.locator("[data-panel-read-error='#services']").count() == 1
