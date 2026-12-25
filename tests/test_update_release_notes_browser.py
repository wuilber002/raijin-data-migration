import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


def test_notes_cancel_slow_history_and_ignore_late_catalogue(page):
    source = Path('app/static/console-auth-ui.js').read_text()
    modal = source[source.index('    const releaseNotesModal ='):source.index('    const createUserModal =')]
    show = source[source.index('    const showReleaseNotes ='):source.index('    updateCommitsModal.querySelector("[data-close-update-commits]")')]
    page.clock.install()
    page.add_script_tag(content=Path('app/static/console-panel-reads.js').read_text())
    page.add_script_tag(content="""(()=>{
      const escapeHtml=String;
      const apiCall=(_,options)=>new Promise(resolve=>{window.pending={...options,resolve}});
      window.fetch=(_,options)=>new Promise(resolve=>{window.catalog={...options,resolve}});
    """ + modal + show + 'window.showNotes=showReleaseNotes;})();')
    page.evaluate('()=>{window.first=showNotes()}')
    notice = page.locator('[data-panel-read-progress]')
    page.clock.fast_forward(120001)
    assert 'demorando' in notice.inner_text()
    page.clock.fast_forward(180000)
    assert 'pendente' in notice.inner_text()
    page.evaluate("document.querySelector('#console-release-notes-modal').dispatchEvent(new Event('raijin:modal-closed'))")
    assert page.evaluate('pending.signal.aborted && pending.readTimeoutMs===0')
    assert notice.count() == 0
    page.evaluate('()=>{pending.resolve({});return first}')
    page.evaluate("()=>{window.second=showNotes({impact:{commits:[{revision:'a',subject:'antigo'}]}})}")
    page.locator('[data-close-release-notes]').click()
    assert page.evaluate('catalog.signal.aborted')
    page.evaluate('showNotes({impact:{commits:[]}})')
    page.evaluate('()=>{catalog.resolve({ok:false});return second}')
    assert 'indisponível' in page.locator('#console-release-notes-content').inner_text()


def test_notes_match_only_applied_commits_and_warn_when_partial(page):
    source = Path('app/static/console-auth-ui.js').read_text()
    modal = source[source.index('    const releaseNotesModal ='):source.index('    const createUserModal =')]
    show = source[source.index('    const showReleaseNotes ='):source.index('    updateCommitsModal.querySelector("[data-close-update-commits]")')]
    page.add_script_tag(content='''(()=>{
      const escapeHtml = value => String(value).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
      window.fetch=async()=>({ok:true,json:async()=>({'a'.repeat(40):{title:'Teste',description:'Descrição'}})});
    '''.replace("{'a'.repeat(40):", "{['a'.repeat(40)]:") + modal + show + '''
      window.showNotes=showReleaseNotes;
    })();''')
    page.evaluate("showNotes({impact:{commits:[{revision:'a'.repeat(40)},{revision:'b'.repeat(40)}],commit_count:2}})")
    page.wait_for_selector('#console-release-notes-modal:not(.hidden)')
    assert page.get_by_text('Descrição', exact=True).is_visible()
    assert page.get_by_text('Lista parcial:', exact=False).is_visible()
    page.locator('[data-close-release-notes]').click()
    assert 'hidden' in page.locator('#console-release-notes-modal').get_attribute('class')
    page.evaluate("showNotes({impact:{commits:[{revision:'b'.repeat(40)}],commit_count:1}})")
    page.wait_for_selector('#console-release-notes-content:has-text("Notas descritivas indisponíveis")')
    assert page.get_by_text('Descrição', exact=True).count() == 0
    page.evaluate("""showNotes({impact:{commits:[
      {revision:'a'.repeat(40),release_note:{title:'Nova <img>',description:'Nota nova'}},
      {revision:'b'.repeat(40),subject:'Técnico',release_skip:true}],commit_count:2}})""")
    assert page.get_by_text('Nota nova', exact=True).is_visible()
    content = page.locator('#console-release-notes-content')
    assert 'Nova <img>' in content.inner_text()
    assert not content.locator('img').count()
    assert 'Técnico' not in content.inner_text() and 'incompleto' not in content.inner_text()
    page.evaluate("showNotes({impact:{commits:[{release_skip:true}],commit_count:1}})")
    assert 'apenas alterações técnicas' in content.inner_text()


@pytest.mark.parametrize('width',[1245,390])
def test_installed_notes_button_reopens_from_settings(page,width):
    from test_copy_retry_browser import production_styles
    shell=Path('app/static/index.html').read_text()
    source=Path('app/static/console-auth-ui.js').read_text()
    modal=next(line for line in shell.splitlines() if '<section id="settings-topic-modal"' in line)
    template=next(line for line in shell.splitlines() if '<template id="console-installed-notes-template"' in line)
    section=source[source.index('<section class="card" id="console-update-section"'):source.index('<section class="card" id="console-application-logs-section"')]
    topics=shell[shell.index('let activeSettingsTopic='):shell.index("document.addEventListener('click',event=>{if(!event.target.closest('.settings-menu'))")]
    page.set_viewport_size({'width':width,'height':800})
    page.set_content(modal+template+'<main id="view-settings">'+section+
        '<section id="console-application-logs-section"><h2>Application logs</h2></section>'+
        '<section id="console-users-section"><h2>User management</h2></section></main>')
    page.add_style_tag(content=production_styles(shell))
    notes=source[source.index('    const releaseNotesModal ='):source.index('    const createUserModal =')]
    show=source[source.index('    const showReleaseNotes ='):source.index('    updateCommitsModal.querySelector("[data-close-update-commits]")')]
    start=source.index('    const installedNotes =')
    bind=source[start:source.index('    query("#console-update-section").addEventListener', start)]
    page.add_script_tag(content="""(()=>{
      const query=s=>document.querySelector(s),escapeHtml=s=>s.replaceAll('<','&lt;');
      const apiCall=async path=>{if(path!='/api/admin/updates/release-notes')throw Error(path);
        return {impact:{commits:[{revision:'b'.repeat(40),subject:'Aplicado <img>'}]}}};
      window.fetch=async()=>({ok:false});
      query('#console-update-section h2').textContent=query('#settings-topic-modal-title').textContent='Atualizações da plataforma';
      const applyAuthTranslations=()=>{};
    """+notes+show+bind+'})();')
    page.add_script_tag(content="const $=selector=>document.querySelector(selector);window.raijinConsoleRole='ADMIN';"+topics)
    page.evaluate("openSettingsSection('console-update-section')")
    assert page.locator('h2:visible').count()==1
    button=page.locator('#console-installed-notes')
    card=page.locator('#console-update-section').bounding_box()
    assert button.inner_text().split()==['Release','Notes','da','Última','atualização']
    check=page.locator('#console-update-check')
    check.evaluate("(el)=>el.textContent='Verificar atualizações'")
    install=page.locator('#console-update-apply')
    for primary in (check, install):
        if primary is install:
            check.evaluate("el=>el.classList.add('hidden')")
            install.evaluate("el=>{el.textContent='Instalar atualização';el.classList.remove('hidden')}")
        assert page.locator('.console-update-actions button:visible').evaluate_all(
            'buttons=>buttons.map(b=>b.id)') == [primary.get_attribute('id')]
        font='el=>[getComputedStyle(el).fontSize,getComputedStyle(el).fontWeight]'
        assert button.evaluate(font)==primary.evaluate(font)
        left=primary.bounding_box()
        right=button.bounding_box()
        assert 0<left['x']-card['x']<32
        close=page.locator('.settings-header-actions button:last-child').bounding_box()
        assert right['x']+right['width'] < close['x']
        assert abs(right['y']-close['y'])<4
        assert right['y'] < card['y']
    for _ in range(2):
        page.evaluate("openSettingsSection('console-update-section')")
        assert page.locator('.settings-header-actions #console-installed-notes').count()==1
        button.click(timeout=3000)
        page.get_by_text('Aplicado <img>',exact=True).wait_for(timeout=3000)
        assert page.locator('#console-release-notes-content img').count()==0
        page.locator('[data-close-release-notes]').click(timeout=3000)
        for topic in ('console-application-logs-section','console-users-section'):
            page.evaluate("openSettingsSection",topic)
            assert page.locator('#settings-topic-modal-content #'+topic).count()==1
            assert button.count()==0
        page.evaluate("closeSettingsTopicModal()")
        assert button.count()==0
