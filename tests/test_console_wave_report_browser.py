"""All visible wave-report sections share one response, not three requests."""

import json
import os
from pathlib import Path

import pytest

from console_freshness_browser import install_freshness

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


@pytest.fixture
def page():
    playwright = pytest.importorskip('playwright.sync_api')
    source = Path('app/static/index.html').read_text()
    base = source[source.index('function reportContext(id)'):source.index('function restoreAvailabilityMarkup(')]
    closing = next(line for line in source.splitlines() if line.startswith('function closeWaveReportModal('))
    summary = next(line for line in source.splitlines() if line.startswith('const reportBeforeOperationalSummary=report;'))
    failure_start = source.index('  // Failure evidence is deliberately loaded from the durable wave report,')
    failure = source[failure_start:source.index('</script>', failure_start)]
    with playwright.sync_playwright() as runner:
        browser = runner.chromium.launch(headless=True)
        page = browser.new_page()
        page.set_content('<div id="wave-report-modal" class="hidden"><h2 id="wave-report-title"></h2>'
            '<div id="wave-report-content"></div></div>')
        catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
                  for locale in ('en-US','pt-BR')}
        page.evaluate("""catalogs=>{
          window.t=(key,values={})=>(catalogs[raijinLocale()][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
        }""",catalogs)
        page.evaluate('''() => {
          window.$=s=>document.querySelector(s);window.selectedWave='';
          window.escape=v=>String(v).replaceAll('<','&lt;');window.fmt=String;window.bytes=String;
          window.duration=String;window.raijinLocale=()=> 'pt-BR';window.calls=[];window.sections=[];
          window.uiText=value=>value;
          window.openModal=selector=>$(selector).classList.remove('hidden');
          window.closeModal=selector=>$(selector).classList.add('hidden');
          for(const name of ['renderWaveReportSummary','renderRestoreDiagnosis','renderWaveTimeline',
              'renderWaveReportOverall','renderRestoreRequirement'])window[name]=d=>sections.push({name,data:d});
          window.payload={wave_id:64,status:'RESTORING',objects:2402,bytes:2**40,
            object_states:{RESTORE_REQUESTED:2402},tasks:[{id:407,kind:'POLL_RESTORE',state:'READY',attempts:1}],
            restore_attempts:[{id:15,submission:'AWS_ACCEPTED',status:'Active',expected:2402,succeeded:0,failed:0}],
            integrity:{verified:0,failed:0,pending:2402},
            transfer_failure_evidence:[{objects:2,sample_queue_item_ids:[12,11],evidence:{message:'sample failure'}}]};
          window.api=async path=>{calls.push(path);return path.endsWith('/report')?payload:
            {items:[{key:'object-one',size_bytes:1,state:'RESTORE_REQUESTED'}]}};
        }''')
        page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
        confirmation = source[source.index('async function confirmLocalizedAction('):source.index('function openAwsSecretTemplateModal(')]
        page.add_script_tag(content=base+'\n'+confirmation+'\n'+closing+'\n'+summary+'\n'+failure)
        page.add_script_tag(path='app/static/s3-tier-chart.js')
        page.add_script_tag(path='app/static/wave-report-tiers.js')
        yield page
        browser.close()


def test_report_interpolates_counts_in_english(page):
    page.evaluate("raijinLocale=()=> 'en-US'")
    page.evaluate('report(64)')
    report = page.locator('#wave-report-content')
    assert '2402 objects' in report.inner_text()
    assert '0 verified · 0 failed · 2402 pending' in report.inner_text()
    assert 'Attempt #15' in report.inner_text()
    assert 'attempts: 1' in report.inner_text()
    assert 'First 1 objects' in report.inner_text()


def test_partial_restore_report_keeps_batch_denominator_and_distinguishes_availability(page):
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(content=html[html.index('function restoreDiagnosisMessage('):html.index('function waveReportTaskLabel(')])
    page.evaluate("""()=>{
      payload.objects=1052;
      payload.restore_attempts=[{id:42,status:'Complete',expected:693,succeeded:693,failed:0}];
      payload.restore_diagnosis={effective_accepted:692,pending_evidence:1,unexpected_failed:0,
         action_required:true,summary:'1 object(s) reported PENDING_EVIDENCE'};
      payload.polling={state:'READY'};
      renderRestoreDiagnosis(payload);
    }""")
    card=page.locator('.restore-diagnosis')
    assert '692 / 693 aceitos' in card.inner_text()
    assert 'Não solicite um novo restore' in card.inner_text()
    page.evaluate("""()=>{
      raijinLocale=()=> 'en-US';
      $('.restore-diagnosis').remove();
      payload.polling.state='SUCCEEDED';
      renderRestoreDiagnosis(payload);
    }""")
    assert '692 / 693 accepted' in card.inner_text()
    assert 'Do not submit a new restore' in card.inner_text()
    assert 'warning' in card.get_attribute('class').split()
    for state, message in [('AVAILABLE','available at the last check'),('IN_PROGRESS','Wait for the next'),
                           ('ARCHIVED','before approving an individual restore')]:
        page.evaluate("""state=>{
          $('.restore-diagnosis').remove();
          payload.restore_diagnosis.pending_availability=state;
          renderRestoreDiagnosis(payload);
        }""",state)
        assert message in card.inner_text()
        assert 'warning' in card.get_attribute('class').split()
    page.evaluate("raijinLocale=()=> 'pt-BR';document.dispatchEvent(new Event('raijin:language-changed'))")
    assert 'Atenção' in card.inner_text() and 'arquivados' in card.inner_text()
    page.evaluate("""()=>{
      $('.restore-diagnosis').remove();
      payload.restore_diagnosis.unexpected_failed=1;
      payload.restore_diagnosis.recommended_action='Review AWS failure';
      renderRestoreDiagnosis(payload);
    }""")
    assert 'error' in card.get_attribute('class').split()


def test_restore_observation_and_single_file_approval(page):
    page.evaluate("""()=>{
      payload.restore_observations=[{attempt_id:42,object_id:7,object_key:'archive <file>',
        observed_at:'2026-12-25T12:00:00Z',state:'ARCHIVED',can_recover:true}];
      window.raijinConsoleRole='OPERATOR';
      window.reportDate=value=>value;
      window.ask=async()=>false;
      const original=window.api;
      window.api=async(path,options)=>{
        if(path.endsWith('/recover')){
          window.restoreApproval={path,method:options.method,body:JSON.parse(options.body)};
          return {state:'APPROVED'};
        }
        return original(path,options);
      };
    }""")
    page.evaluate('report(64)')
    area=page.locator('.restore-object-observations')
    assert 'archive <file>' in area.inner_text()
    assert 'nenhum restore ativo observado' in area.inner_text()
    button=area.get_by_role('button',name='Aprovar restore deste arquivo')
    button.click()
    assert page.evaluate('typeof restoreApproval')=='undefined'
    page.evaluate("""()=>{
      window.raijinLocale=()=> 'en-US';
      document.dispatchEvent(new Event('raijin:language-changed'));
      window.ask=async()=>true;
    }""")
    area.get_by_role('button',name='Approve restore for this file').click()
    assert page.evaluate('restoreApproval')=={
        'path':'/api/waves/64/restore-attempts/42/objects/7/recover','method':'POST','body':{'confirmed':True}}
    assert 'Individual restore approved' in area.inner_text()
    assert area.get_by_role('button').count()==0


def test_reusable_chart_has_only_name_tooltip_and_visible_size(page):
    html=Path('app/static/index.html').read_text()
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('const bytes = ')).replace('const bytes = ', 'window.bytes = '))
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    page.add_script_tag(content=next(line for line in html.splitlines() if line.startswith('(()=>{const tooltip=document.createElement(')))
    page.add_style_tag(content='.hidden{display:none}.raijin-tooltip{position:fixed;pointer-events:none}'+
        '\n'.join(line for line in html.splitlines() if line.startswith('.s3-tier-')))
    page.evaluate("""()=>{
      const host=document.body.appendChild(document.createElement('div'));
      window.plot=size=>RaijinS3TierChart.render(host,
        [{storage_class:'STANDARD',bytes:size,objects:5}],{metric:'bytes'});
      plot(120);
    }""")
    popup=page.locator('.raijin-tooltip')
    pie=page.locator('.s3-tier-slice')
    pie.hover(timeout=5000)
    assert not popup.is_visible()
    assert page.locator('li').inner_text()=='120 B'
    page.locator('li svg').hover(timeout=5000)
    assert popup.is_visible() and popup.inner_text()=='S3 STANDARD'
    page.mouse.move(0,0)
    for n,unit in enumerate(['B','KB','MB','GB','TB','PB']):
        page.evaluate('plot(1.5*1024**'+str(n)+')' if n else 'plot(1)')
        assert page.locator('li').inner_text()==('1,5 ' if n else '1 ')+unit
    page.evaluate('plot(0)')
    assert page.locator('li').inner_text()=='0 B'
    assert pie.count()==0 and page.locator('li svg').count()==1
    assert page.evaluate('calls.length')==0


def test_wave_tiers_and_error_summary(page):
    page.add_script_tag(path='app/static/s3-tier-icon.js')
    page.evaluate("""async () => {
      payload.objects=4;
      payload.storage_tiers=[
        {storage_class:'GLACIER',objects:3,bytes:100,transferred_objects:1,transferred_bytes:80},
        {storage_class:'STANDARD',objects:1,bytes:0,transferred_objects:0,transferred_bytes:0}
      ];
      payload.tasks=[1,2].map(id=>({id,kind:'TRANSFER',state:'FAILED',error:'Disk full',attempts:1}));
      payload.transfer_failure_evidence=[1,2].map(id=>({objects:1,sample_queue_item_ids:[id],
        evidence:{aws:{operation:'GetObject',error_code:'AccessDenied',request_id:String(id)}}}));
      await report(64);
    }""")
    chart = page.locator('#wave-report-content > .wave-tiers:first-child')
    assert chart.locator('li').all_inner_texts()==['75%','25%']
    assert chart.locator('li i').count()==0
    slices = chart.locator('.s3-tier-slice')
    assert slices.count()==2
    assert slices.first.get_attribute('data-rich-help') is None
    assert slices.first.get_attribute('fill')==chart.locator('li svg').first.get_attribute('stroke')
    chart.locator('li svg').first.focus()
    assert slices.first.evaluate("el=>el.classList.contains('highlight')")
    assert chart.locator('li svg').first.get_attribute('data-rich-help')=='S3 GLACIER'
    assert 'Tamanho: 0' in chart.locator('tbody th svg').last.get_attribute('data-rich-help')
    assert chart.locator('tbody th svg').last.get_attribute('aria-label')=='S3 STANDARD'
    assert '33,33%' in chart.locator('td').first.inner_text()
    assert chart.locator('select option').all_text_contents()==['Porcentagem','Arquivos','Tamanho']
    chart.locator('select').select_option('bytes')
    assert chart.locator('circle.s3-tier-slice').count()==1
    assert chart.locator('li').all_inner_texts()==['100','0']
    assert chart.locator('li svg').first.get_attribute('data-rich-help')=='S3 GLACIER'
    assert chart.locator('td').first.inner_text().strip() == '80 / 100'
    assert chart.locator('td div div').first.evaluate('el=>el.style.width') == '80%'
    chart.locator('select').select_option('objects')
    assert chart.locator('li').all_inner_texts()==['3','1']
    assert '1 / 3' in chart.locator('td').first.inner_text()
    assert page.locator('.transfer-failure-evidence').count() == 1
    assert page.locator('li.error').all_text_contents() == ['Disk full × 2']
    history = page.locator('.wave-error-history')
    assert not history.locator('li.error').is_visible()
    assert not page.locator('.transfer-failure-evidence').is_visible()
    requests = page.evaluate('calls.length')
    history.locator('summary').click()
    assert history.locator('li.error').is_visible()
    assert page.locator('.transfer-failure-evidence').is_visible()
    history.locator('summary').press('Enter')
    assert not history.locator('li.error').is_visible()
    assert page.evaluate('calls.length') == requests
    assert page.evaluate('payload.transfer_failure_evidence.length') == 2


def test_slow_legacy_sample_never_delays_report_and_failure_preserves_sections(page):
    page.evaluate("""()=>{
      window.optionsSeen=[];
      api=(path,options)=>{
        calls.push(path);optionsSeen.push(options.managedRead);
        if(path.endsWith('/report'))return new Promise(resolve=>window.resumeReport=()=>resolve(payload));
        return new Promise((_,reject)=>window.failSample=()=>reject(Error('unavailable')));
      };
      window.opened=report(64);void report(64);
    }""")
    assert page.locator('#wave-report-modal').is_visible()
    assert page.locator('[data-report-status]').is_visible()
    page.wait_for_function('Boolean(window.resumeReport)')
    page.evaluate('resumeReport()')
    page.wait_for_function('Boolean(window.failSample)&&sections.length===5')
    assert page.evaluate('optionsSeen')==[True,True]
    assert 'Tentativa #15' in page.locator('#wave-report-content').inner_text()
    page.evaluate('failSample()')
    page.wait_for_function("document.querySelector('#wave-object-sample').textContent.includes('indisponível')")
    assert page.locator('a[download]').count()==1
    assert page.evaluate('calls.length')==2


def test_failed_refresh_does_not_leave_cancelled_sample_waiting(page):
    page.evaluate("""()=>{
      api=path=>path.endsWith('/report')?payload:new Promise(()=>{window.waiting=true});
      void report(64);
    }""")
    page.wait_for_function('window.waiting')
    page.evaluate("""async()=>{
      api=async()=>{throw Error('server unavailable')};
      await report(64).catch(()=>null);
    }""")
    assert 'interrompida' in page.locator('#wave-object-sample').inner_text()
    assert 'Versão anterior preservada' in page.locator('[data-report-status]').inner_text()
    assert page.locator('a[download]').count()==1
    page.evaluate("()=>{api=async path=>path.endsWith('/report')?payload:{items:[]}}")
    page.get_by_role('button',name='Tentar novamente').click()
    page.wait_for_function("document.querySelector('#wave-object-sample').innerText.includes('Sem objetos')")
    assert page.locator('[data-report-status]').count()==0


def test_report_read_error_switches_language_without_retry(page):
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate("""async catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      api=async path=>{calls.push(path);throw Error('S3 response text');};
      await report(64).catch(()=>null);
    }""",catalogs)
    notice=page.locator('[data-report-status]')
    assert 'Relatório indisponível' in notice.inner_text()
    notice.get_by_role('button').focus()
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert 'Report unavailable. S3 response text' in notice.inner_text()
    assert notice.get_by_role('button',name='Try again').evaluate('node=>document.activeElement===node')
    assert page.evaluate('calls.length')==1


def test_wave_report_rejects_other_identity_and_discards_sample_after_project_change(page):
    page.evaluate("""()=>{
      window.raijinSelectedProjectId=1;
      api=(path,options)=>path.endsWith('/report')?payload:new Promise(resolve=>{
        window.sampleSignal=options.signal;window.releaseSample=resolve;
      });
      void report(64);
    }""")
    page.wait_for_function('Boolean(window.releaseSample)')
    page.evaluate("""()=>{
      window.raijinSelectedProjectId=2;
      document.dispatchEvent(new Event('raijin:project-changed'));
      releaseSample({items:[{key:'late-object',size_bytes:1,state:'RESTORED'}]});
    }""")
    assert page.evaluate('sampleSignal.aborted')
    assert 'late-object' not in page.locator('#wave-report-content').text_content()
    assert 'hidden' in page.locator('#wave-report-modal').get_attribute('class')
    page.evaluate('report(65).catch(()=>null)')
    assert 'outra wave' in page.locator('[data-report-status]').inner_text()
    assert not page.locator('a[download]').count()


def test_one_report_response_is_shared_by_summary_diagnosis_timeline_and_failure_sections(page):
    page.evaluate('''async () => {window.returned=await report(64)}''')
    assert page.evaluate('calls') == ['/api/waves/64/report', '/api/waves/64/objects?limit=20']
    assert page.evaluate('returned===payload && sections.length===5 && sections.every(item=>item.data===payload)')
    assert page.locator('#wave-report-title').inner_text() == 'Relatório da onda #64'
    assert page.locator('.transfer-failure-evidence').count() == 1
    assert not page.locator('.transfer-failure-evidence').is_visible()
    page.locator('.wave-error-history > summary').click()
    assert 'sample failure' in page.locator('.transfer-failure-evidence').inner_text()
    assert 'Tentativa #15' in page.locator('#wave-report-content').inner_text()
    assert '#407' in page.locator('#wave-report-content').inner_text()
    assert page.locator('a[download="wave-64-report.json"]').count() == 1
    page.evaluate('''async () => {payload={...payload,status:'RESTORED',transfer_failure_evidence:[]};await report(64)}''')
    assert page.evaluate('calls.filter(path=>path.endsWith("/report")).length') == 2
    assert page.locator('.transfer-failure-evidence').count() == 0
    assert page.locator('.wave-error-history').count() == 0
    assert 'RESTORED' in page.locator('#wave-report-content').inner_text()


def test_late_report_cannot_replace_a_newer_wave_or_render_its_wrapped_sections(page):
    page.evaluate('''() => {
      window.pending={};api=(path,options)=>new Promise(resolve=>pending[path]={resolve,signal:options.signal});
      window.first=report(64);
    }''')
    page.wait_for_function("Boolean(pending['/api/waves/64/report'])")
    page.evaluate('void (window.second=report(65))')
    page.wait_for_function("Boolean(pending['/api/waves/65/report'])")
    assert page.evaluate("pending['/api/waves/64/report'].signal.aborted")
    page.evaluate("pending['/api/waves/65/report'].resolve({...payload,wave_id:65})")
    page.wait_for_function("pending['/api/waves/65/objects?limit=20']!==undefined")
    page.evaluate('''async () => {
      pending['/api/waves/65/objects?limit=20'].resolve({items:[]});await second;
      pending['/api/waves/64/report'].resolve(payload);
      window.obsolete=await first;
    }''')
    assert page.evaluate('obsolete===null && sections.length===5 && sections.every(item=>item.data.wave_id===65)')
    assert page.locator('#wave-report-title').inner_text() == 'Relatório da onda #65'
    assert page.locator('.transfer-failure-evidence').count() == 1


def test_published_object_sample_uses_one_report_read_without_inventory_request(page):
    page.evaluate('''() => {payload={...payload,object_sample:{reference:'APPLIED_REPORT_SAMPLE',order:'OBJECT_ID_ASC',
      total:2402,limit:20,offset:0,items:[{id:12,key:'published-key',size_bytes:1,state:'RESTORED'}]}}}''')
    page.evaluate('report(64)')
    assert page.evaluate('calls') == ['/api/waves/64/report']
    assert 'Amostra persistida: 1 objeto(s), por ID' in page.locator('#wave-report-content').inner_text()
    assert 'published-key' in page.locator('#wave-report-content').inner_text()


def test_signed_failures_attach_to_actual_report_wrapper_without_an_extra_request(page):
    install_freshness(page)
    page.add_script_tag(content=Path('app/static/wave-report-failure-pages.js').read_text())
    page.evaluate('''() => {
      payload={...payload,object_sample:{reference:'APPLIED_REPORT_SAMPLE',order:'OBJECT_ID_ASC',total:2402,limit:20,offset:0,items:[]},
        failure_pages:{protocol:2,wave_id:64,generation:'c'.repeat(32),source_version:44,
          sampled_at:'2026-12-04T03:00:00+00:00',sample_size:2,group_count:1,limit:5,next:null},
        transfer_failure_evidence:[{representative_id:12,objects:2,sample_queue_item_ids:[12,11],signature:'b'.repeat(64),
          complete:false,evidence:{message:'bounded preview'},evidence_file:{cursor:'reference.'+'a'.repeat(64),
            filename:'wave-64-failure-12.json',size_bytes:'12345',media_type:'application/json'}}]};
    }''')
    page.evaluate('report(64)')
    assert page.evaluate('calls') == ['/api/waves/64/report']
    assert page.locator('.transfer-failure-evidence').count() == 0
    assert page.locator('.wave-report-failure-pages').count() == 1
    assert not page.locator('.wave-report-failure-pages').is_visible()
    page.locator('.wave-error-history > summary').click()
    assert page.locator('.wave-report-failure-pages').is_visible()
    assert 'bounded preview' in page.locator('.wave-report-failure-pages').inner_text()
    assert page.locator('.wave-report-failure-pages a').get_attribute('download') == 'wave-64-failure-12.json'
    assert page.locator('#wave-report-title').inner_text() == 'Relatório da onda #64'


def test_saved_object_sample_uses_manifest_order_and_never_requests_current_objects(page):
    page.evaluate('''() => {payload={...payload,status:'SUPERSEDED',archive_pages:{protocol:1,wave_id:64},
      object_sample:{reference:'ARCHIVED_REPORT_SAMPLE',order:'SAVED_MANIFEST_ORDER',total:2402,limit:20,offset:0,
        items:[{id:12,key:'saved-key-preview',size_bytes:1,state:'RESTORED'}]}}}''')
    page.evaluate('report(64)')
    assert page.evaluate('calls')==['/api/waves/64/report']
    content=page.locator('#wave-report-content').inner_text()
    assert 'na ordem do manifesto' in content and 'nomes longos podem ser prévias' in content
    assert 'saved-key-preview' in content


@pytest.mark.parametrize('sample', [dict(items=[], total=0),
    dict(reference='APPLIED_REPORT_SAMPLE', order='OBJECT_ID_ASC', items=[None], total=2402),
    dict(reference='ARCHIVED_REPORT_SAMPLE', order='SAVED_MANIFEST_ORDER', items=[], total=2402)])
def test_invalid_published_sample_is_not_recomputed_through_legacy_endpoint(page, sample):
    page.evaluate('value=>{payload={...payload,object_sample:value}}', sample)
    page.evaluate('''async () => {
      try{await report(64)}catch(error){window.sampleFailure=error.message}}''')
    assert 'nenhum recálculo' in page.evaluate('sampleFailure')
    assert page.evaluate('calls') == ['/api/waves/64/report']
    assert page.evaluate('sections.length') == 0


def test_closing_modal_aborts_report_and_its_late_response_does_not_reopen_it(page):
    page.evaluate('''async () => {await report(64)}''')
    page.evaluate('''() => {
      window.resolvers=[];api=(path,options)=>new Promise(resolve=>{resolvers.push(()=>resolve(path.endsWith('/report')?payload:{items:[]}));window.readSignal=options.signal});
      window.reading=report(64);
    }''')
    page.wait_for_function('Boolean(window.readSignal)')
    page.evaluate('closeWaveReportModal()')
    assert page.evaluate('readSignal.aborted')
    page.evaluate('''async () => {resolvers.forEach(resolve=>resolve());window.closedResult=await reading}''')
    assert page.evaluate('closedResult===null && sections.length===5')
    assert 'hidden' in page.locator('#wave-report-modal').get_attribute('class')


def test_a_report_failure_is_not_retried_by_each_render_wrapper(page):
    page.evaluate('''async () => {
      api=async path=>{calls.push(path);if(path.endsWith('/report'))throw Error('Preparing persisted report');return {items:[]}};
      try{await report(64)}catch(error){window.failure=error.message}
    }''')
    assert page.evaluate('failure') == 'Preparing persisted report'
    assert page.evaluate('calls.filter(path=>path.endsWith("/report")).length') == 1
    assert page.evaluate('sections.length') == 0


def test_active_failure_remains_visible_outside_collapsed_history(page):
    source = Path('app/static/index.html').read_text()
    page.add_script_tag(content=source[source.index('function reportDate('):source.index('async function retryRestoreEvidence(')])
    page.evaluate("""async () => {
      payload.status='FAILED';
      payload.tasks=[{id:1,state:'FAILED',error:'old failure',kind:'POLL_RESTORE'},
                     {id:2,state:'FAILED',error:'current failure',kind:'SUBMIT_BATCH_RESTORE'}];
      payload.failure_time={task_id:2,failed_at:'2026-12-21T13:18:32Z'};
      await report(64);
    }""")
    banner = page.locator('.wave-report-overall.error')
    assert banner.is_visible() and 'current failure' in banner.inner_text()
    assert banner.locator('time').is_visible()
    assert 'old failure' not in page.locator('#wave-report-content').inner_text()
    page.locator('.wave-error-history > summary').click()
    assert 'old failure' in page.locator('#wave-report-content').inner_text()


def test_real_report_renderers_preserve_timeline_summary_restore_and_evidence_with_one_read(page):
    source = Path('app/static/index.html').read_text()
    helpers = source[source.index('function reportDate('):source.index('const waveReportTaskLabelBeforeRestoreRequirement=')]
    catalogs={locale:json.loads(Path(f'app/static/locales/{locale}.json').read_text())
              for locale in ('en-US','pt-BR')}
    page.evaluate("""catalogs=>{
      window.locale='pt-BR';window.raijinLocale=()=>locale;
      window.t=(key,values={})=>(catalogs[locale][key]||key).replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
      window.uiText=key=>catalogs[locale][key]||key;
    }""",catalogs)
    page.evaluate('''() => {
      window.waveReportTaskLabel=kind=>kind;
      payload={...payload,restore_requirement:{required:true,archive_objects:2402,archive_bytes:2**40},
        summary:{transfer_elapsed_seconds:null,transferred_files:0,transferred_bytes:0,
          failures_or_errors:0,failed_objects:0,failed_tasks:0},
        restore_timing:{requested_at:'2026-12-03T00:00:00Z',requested_objects:2402,available_objects:0},
        restore_diagnosis:{action_required:false,summary:'Restore accepted; awaiting availability',
          recommended_action:'Continue polling',reasons:[],raw_succeeded:2402,effective_accepted:2402},
        timeline:[{code:'RESTORE',label:'Pedido de restore',state:'RECORDED',at:'2026-12-03T00:00:00Z',detail:'AWS accepted'},
          {code:'TRANSFER',label:'Entrega no OCI',state:'IN_PROGRESS',at:null,detail:'1 copiado(s), 2 adotado(s), de 5 objeto(s).'}]};
    }''')
    page.add_script_tag(content=helpers)
    page.evaluate('report(64)')
    content = page.locator('#wave-report-content').inner_text()
    assert page.evaluate('calls.filter(path=>path.endsWith("/report")).length') == 1
    for expected in ('Linha do tempo da wave', 'Pedido de restore', 'AWS accepted',
            'Tempo e execução', 'Status geral: RESTORING', 'Tentativa #15', '#407',
            'Restore accepted; awaiting availability', 'Histórico de erros', 'Baixar relatório JSON'):
        assert expected in content
    assert 'sample failure' not in content
    page.locator('.wave-error-history > summary').click()
    assert 'sample failure' in page.locator('#wave-report-content').inner_text()
    assert page.locator('.transfer-failure-evidence').count() == 1
    page.evaluate("locale='en-US';document.dispatchEvent(new CustomEvent('raijin:language-changed'))")
    assert '1 copied and 2 adopted out of 5 object(s).' in page.locator('.wave-timeline').inner_text()
    assert 'AWS accepted' in page.locator('.wave-timeline').inner_text()
    assert page.evaluate('calls.filter(path=>path.endsWith("/report")).length') == 1
