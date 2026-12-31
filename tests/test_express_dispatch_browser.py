"""Legacy dispatch controls must not be offered, even with a cached response."""

import pytest
from test_incremental_pipeline_browser import configure, page


@pytest.mark.parametrize('role', ['ADMIN', 'OPERATOR', 'VIEWER'])
def test_stale_dispatch_cannot_reactivate_pilot(page, role):
    configure(page, role)
    page.evaluate("""async()=>{
      window.t=key=>key;
      window.writes=[];
      window.fetch=async(path,options={})=>{
        if((options.method||'GET')!=='GET')writes.push(path);
        return new Response(JSON.stringify({items:[],express_recovery_only:true,
          express_dispatch:{state:'EXPIRED',source_id:34,job_id:91,size_bytes:100}}));
      };
      await loadWaveConfigurations();
    }""")
    assert page.locator('#express-dispatch').count()==0
    assert page.evaluate('writes')==[]
