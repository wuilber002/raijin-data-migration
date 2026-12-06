"""Sticky project-wave headers must cover scrolled rows, desktop and mobile."""
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

import pytest

from test_restore_statistics_browser import browser

pytestmark=pytest.mark.skipif(os.getenv('RAIJIN_TEST_BROWSER')!='1',reason='Opt-in Chromium tests')
ROOT=Path(__file__).resolve().parents[1]


def render(browser,width):
    page=browser.new_page(viewport={'width':width,'height':1000})
    page.route('**/*',lambda route:route.abort())
    columns=['Source','Onda','Estado','Objetos','Tamanho','Tier de restore','Transferência']
    rows=''.join(f'<tr><td>varstation-netskope-bucket</td><td>#{index} · varstation-netskope-bucket-wave-{index:03}</td>'
        '<td>PAUSED</td><td>2.494</td><td>5,00 TB</td><td>BULK</td><td>Aguardando transferência</td></tr>' for index in range(80))
    page.set_content('<section class="card"><div class="project-waves"><h3>Ondas do projeto</h3>'
        '<div class="project-waves-table-wrap"><table><thead><tr>'
        +''.join('<th>'+column+'</th>' for column in columns)+'</tr></thead><tbody>'+rows+'</tbody></table></div></div></section>'
        '<table id="unrelated"><thead><tr><th>Outra lista</th></tr></thead></table>')
    shell=(ROOT/'app/static/index.html').read_text()
    # Preserve actual stylesheet order, including linked production CSS.
    for match in re.finditer(r'<style[^>]*>(.*?)</style>|<link\b[^>]*href="([^"]+\.css(?:\?[^"]*)?)"[^>]*>',shell,re.S):
        content=match[1]
        if content is None:
            path=urlsplit(match[2]).path
            if not path.startswith('/static/'):continue
            content=(ROOT/'app'/path.lstrip('/')).read_text()
        page.add_style_tag(content=content)
    return page


@pytest.mark.parametrize('width',[1440,390])
def test_header_is_opaque_sticky_and_above_rows_in_one_scroll_container(browser,tmp_path,width):
    page=render(browser,width)
    wrapper=page.locator('.project-waves-table-wrap')
    assert wrapper.evaluate('el=>el.scrollHeight>el.clientHeight')
    header=wrapper.locator('th').first
    assert header.evaluate('el=>!["transparent","rgba(0, 0, 0, 0)"].includes(getComputedStyle(el).backgroundColor)')
    assert wrapper.locator('table').evaluate('el=>getComputedStyle(el).display==="table" && getComputedStyle(el).overflowY!=="auto"')
    before=header.bounding_box()
    wrapper.evaluate('el=>el.scrollTop=225')
    page.evaluate('()=>new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)))')
    after=header.bounding_box()
    assert abs(after['y']-before['y'])<1
    assert wrapper.locator('tbody tr').first.bounding_box()['y']<after['y']
    assert header.evaluate('el=>{const r=el.getBoundingClientRect();return document.elementFromPoint(r.x+12,r.y+r.height/2)?.closest("th")===el}')
    assert int(header.evaluate('el=>getComputedStyle(el).zIndex'))>=2
    if width<650:
        assert wrapper.evaluate('el=>el.scrollWidth>el.clientWidth')
        wrapper.evaluate('el=>el.scrollLeft=el.scrollWidth')
        page.evaluate('()=>new Promise(resolve=>requestAnimationFrame(resolve))')
        last=wrapper.locator('th').last
        assert abs(last.bounding_box()['y']-before['y'])<1
        assert last.evaluate('el=>{const r=el.getBoundingClientRect();return document.elementFromPoint(r.right-12,r.y+r.height/2)?.closest("th")===el}')
    assert page.locator('#unrelated th').evaluate('el=>getComputedStyle(el).position==="static"')
    page.screenshot(path=str(tmp_path/f'project-waves-scrolled-{width}.png'),full_page=True)
    page.close()
