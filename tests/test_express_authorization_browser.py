"""The wave modal must not offer legacy single-file preparation."""

import pytest
from test_incremental_pipeline_browser import configure, page


@pytest.mark.parametrize('role', ['ADMIN', 'OPERATOR', 'VIEWER'])
def test_stale_authorization_cannot_reactivate_pilot(page, role):
    configure(page, role)
    page.evaluate("""async()=>{
      window.t=key=>key;
      window.writes=[];
      window.fetch=async(path,options={})=>{
        if((options.method||'GET')!=='GET')writes.push(path);
        return new Response(JSON.stringify({items:[],express_recovery_only:true,
          express_control:{enabled:true,state:'OFF'}}));
      };
      await loadWaveConfigurations();
    }""")
    assert page.locator('#express-preparation').count()==0
    assert page.evaluate('writes')==[]
