import os
from pathlib import Path

import pytest
from test_console_panel_reads_browser import page

pytestmark = pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER') != '1', reason='Opt-in Chromium tests')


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
    assert page.get_by_text('Descrição').is_visible()
    assert page.get_by_text('Lista parcial:', exact=False).is_visible()
    page.locator('[data-close-release-notes]').click()
    assert 'hidden' in page.locator('#console-release-notes-modal').get_attribute('class')
    page.evaluate("showNotes({impact:{commits:[{revision:'b'.repeat(40)}],commit_count:1}})")
    page.wait_for_selector('#console-release-notes-content:has-text("Notas descritivas indisponíveis")')
    assert page.get_by_text('Descrição').count() == 0
