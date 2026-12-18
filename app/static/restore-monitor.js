/* Durable, project-scoped presentation acknowledgement, never wave deletion. */
(() => {
  const baseRender=renderTransferQueue;
  let context=null,queue=null,page=null,request=0,epoch=0,pending=null,removing=null,error='';
  let countBaseline=null;
  const countFields=['total_files','restored_files','transferred_files','failed_files'];
  const countValue=value=>Number.isSafeInteger(value)&&value>=0?value:null;
  function updateCounts(result){
    // Compare only successive trustworthy observations of the same page.
    // Never turn a missing value, retained stale snapshot or page switch into
    // a fabricated increase. Memory is bounded by the five visible waves.
    if(result.read_model&&result.read_model.availability!=='AVAILABLE'){
      countBaseline=null;
      return result;
    }
    const previous=countBaseline?.page===result.page?countBaseline.rows:new Map();
    const next=new Map();
    const items=result.items.map(wave=>{
      const counts=Object.fromEntries(countFields.map(field=>[field,countValue(wave[field])]));
      const old=previous.get(wave.wave_id),deltas={};
      if(old)for(const field of countFields){
        if(counts[field]!==null&&old[field]!==null&&counts[field]>old[field])deltas[field]=counts[field]-old[field];
      }
      next.set(wave.wave_id,counts);
      return {...wave,_file_deltas:deltas};
    });
    countBaseline={page:result.page,rows:next};
    return {...result,items};
  }
  const canWrite=()=>['ADMIN','OPERATOR'].includes(window.raijinConsoleRole);
  const selected=()=>0;
  const isCurrent=(project,token=request)=>token===request&&project===context&&project===selected();
  const scope=()=>context?`project_id=${encodeURIComponent(context)}&`:'';
  const url=number=>`/api/restore-monitor?${scope()}page=${number}&limit=5`;
  function changeContext(project){
    if(context===project)return;
    context=project;queue=null;page=null;countBaseline=null;++epoch;++request;
    pending?.controller.abort();pending?.cleanup();pending=null;removing=null;error='';
    // Invalidate on SELECTION, not on the next (potentially slow) queue read.
    // Never keep another project's waves visible under the new project filter.
    const target=document.querySelector('#transfer-queue');
    if(target){
      const note=document.createElement('p');note.className='hint';note.setAttribute('role','status');
      note.textContent='Carregando acompanhamento do projeto selecionado…';
      target.replaceChildren(note);
    }
  }
  function validPage(value,project,number){
    const integer=Number.isSafeInteger;
    return value&&Object.hasOwn(value,'project_id')&&(value.project_id??0)===project
      &&Array.isArray(value.items)&&integer(value.total_items)&&value.total_items>=0
      &&integer(value.page)&&value.page>=1&&integer(value.total_pages)
      &&value.total_pages===Math.max(1,Math.ceil(value.total_items/5))
      &&value.page===Math.min(number,value.total_pages)
      &&value.items.length===Math.min(5,Math.max(0,value.total_items-(value.page-1)*5))
      &&value.items.every(wave=>wave&&integer(wave.wave_id)&&wave.wave_id>0)
      &&new Set(value.items.map(wave=>wave.wave_id)).size===value.items.length;
  }
  function draw(){
    if(!isCurrent(context))return;
    if(!queue){
      const note=document.querySelector('#transfer-queue>[role=status],#transfer-queue>[role=alert]');
      if(note){
        note.className=error?'warning':'hint';note.setAttribute('role',error?'alert':'status');
        note.textContent=error||'Carregando acompanhamento do projeto selecionado…';
      }
      return;
    }
    const live=new Map((queue.waves||[]).map(wave=>[wave.wave_id,wave]));
    const items=(page?.items||[]).map(wave=>{
      const current=live.get(wave.wave_id),same=current?.status===wave.status;
      const transferClock=['TRANSFERRING','TRANSFER_DRAINING','RESTORE_DRAINING','RESTORED'].includes(wave.status);
      // Keep richer task clocks only for the SAME state. Never let an older
      // queue response overwrite totals/status or revive a completed clock.
      return {...current,...wave,
        operational_state:same?(current.operational_state||wave.status):wave.operational_state,
        operational_state_since:transferClock?wave.operational_state_since:(same&&wave.status!=='COMPLETED'?current.operational_state_since:null),
        operational_state_elapsed_seconds:transferClock?null:(same&&wave.status!=='COMPLETED'?current.operational_state_elapsed_seconds:null),
        state_history:same?current.state_history:[],
        restore:{...wave.restore,...(same?current.restore:{})}};
    });
    baseRender({...queue,waves:items,planned_lookahead:[],restore_monitor:true});
    const panel=document.querySelector('#transfer-queue .restore-operation');if(!panel)return;
    panel.dataset.projectId=String(context);
    const heading=panel.querySelector('.queue-panel-heading .hint');
    if(heading)heading.textContent=page?`${page.total_items} wave(s) no acompanhamento`:'Carregando acompanhamento…';
    panel.setAttribute('aria-busy',String(Boolean(pending||removing)));
    const help=panel.querySelector('h3 .help');
    if(help)help.dataset.help='Em transferência, em restore, agendadas, tentativas interrompidas e concluídas, nesta ordem. Dentro de cada grupo, ID crescente. Waves pausadas ou impedidas só aparecem se já tiveram tentativa de processamento. SUPERSEDED não aparece aqui: permanece somente no histórico em Migrações.';
    if(page?.read_model){
      const info=document.createElement('p');info.className='hint restore-monitor-publication';
      const stamp=new Date(page.read_model.computed_at),valid=Number.isFinite(stamp.getTime());
      info.textContent=`${page.read_model.availability==='STALE'?'Consolidação desatualizada':'Dados consolidados'}${valid?` · ${stamp.toLocaleString('pt-BR')}`:''}`;
      if(page.read_model.availability==='STALE')info.classList.add('warning');
      panel.querySelector('.queue-panel-heading')?.after(info);
    }
    if(!items.length&&page){const empty=panel.querySelector('td[colspan]');if(empty)empty.textContent='Nenhuma wave pendente de remoção nesta página.';}
    if(!page){const empty=panel.querySelector('td[colspan]');if(empty)empty.textContent=error?'Acompanhamento indisponível no momento.':'Carregando acompanhamento…';}
    for(const link of panel.querySelectorAll('.queue-wave-link')){
      const id=Number(link.getAttribute('onclick')?.match(/showQueuedRestore\((\d+)\)/)?.[1]);
      const wave=items.find(item=>item.wave_id===id);
      if(wave?.status!=='COMPLETED'||!wave.can_dismiss)continue;
      const button=document.createElement('button');button.type='button';button.className='secondary restore-monitor-dismiss';
      button.textContent='Remover da lista';button.dataset.restoreMonitorDismiss=String(id);
      button.setAttribute('aria-label',`Remover wave #${id} somente desta lista`);
      button.disabled=!canWrite()||Boolean(removing);button.dataset.requiredRole='OPERATOR';
      if(removing===id)button.textContent='Removendo…';
      button.dataset.help='Retira esta wave concluída somente do acompanhamento. A wave, os arquivos e o histórico são preservados.';
      button.addEventListener('click',()=>void dismiss(id));link.parentElement.append(button);
    }
    const nav=document.createElement('div');nav.className='restore-monitor-navigation';
    const previous=document.createElement('button'),next=document.createElement('button'),counter=document.createElement('span');
    previous.type=next.type='button';previous.className=next.className='secondary';
    previous.textContent='<';next.textContent='>';
    previous.setAttribute('aria-label','Página anterior');next.setAttribute('aria-label','Próxima página');
    counter.className='restore-monitor-page';counter.setAttribute('aria-live','polite');
    counter.textContent=`${page?.page||1}/${page?.total_pages||1}`;
    previous.disabled=!page||page.page<=1||Boolean(pending||removing);
    next.disabled=!page||page.page>=page.total_pages||Boolean(pending||removing);
    previous.addEventListener('click',()=>void load(page.page-1));
    next.addEventListener('click',()=>void load(page.page+1));
    nav.setAttribute('role','navigation');nav.setAttribute('aria-label','Páginas do acompanhamento de waves');
    nav.append(previous,counter,next);panel.append(nav);
    if(error){const note=document.createElement('p');note.className='warning';note.setAttribute('role','alert');note.textContent=error;panel.append(note);}
  }
  async function load(number=page?.page||1){
    if(context==null||!isCurrent(context)||pending||removing)return;
    const token=++request,project=context,path=url(number),controller=new AbortController();
    let note=null;
    const warn=text=>{
      if(!isCurrent(project,token)||controller.signal.aborted)return;
      const target=document.querySelector('#transfer-queue');if(!target)return;
      if(!note){note=document.createElement('p');note.className='hint';note.setAttribute('role','status');note.dataset.restoreMonitorProgress='';target.before(note)}
      note.textContent=text;
    };
    const slow=setTimeout(()=>warn('O acompanhamento está demorando mais que o habitual. Os dados serão exibidos quando disponíveis.'),120000);
    const waiting=setTimeout(()=>warn('O acompanhamento continua pendente. Os dados serão exibidos quando disponíveis.'),300000);
    const cleanup=()=>{clearTimeout(slow);clearTimeout(waiting);note?.remove()};
    pending={path,controller,cleanup};draw();
    try{
      const queueView=document.querySelector('#view-queue');
      const visible=()=>!queueView||queueView.classList.contains('active');
      const read=async()=>{
        try{return await window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true,visible,visibilityTarget:queueView})}
        catch(failure){
          if(isCurrent(project,token)&&!controller.signal.aborted){
            error=failure?.status===503?failure.message:
              'Não foi possível atualizar o acompanhamento. A lista pode estar desatualizada; aguarde a próxima atualização.';
            draw();
          }
          throw failure;
        }
      };
      const result=window.RaijinPanelReads.retryTransient
        ?await window.RaijinPanelReads.retryTransient(read,controller.signal,{
          visible,visibilityTarget:queueView}):await read();
      if(!isCurrent(project,token))return;
      if(!validPage(result,project,number)){
        console.warn('Raijin: resposta de acompanhamento rejeitada',{project_id:project||null,
          response_project_id:result?.project_id,page:number});
        throw new Error('Resposta de acompanhamento incompatível');
      }
      page=updateCounts(result);error='';
    }catch(failure){if(isCurrent(project,token))error=failure.status===503?failure.message:
      'Não foi possível atualizar o acompanhamento. A lista pode estar desatualizada; aguarde a próxima atualização.';}
    finally{cleanup();if(token===request){pending=null;draw();}}
  }
  async function dismiss(id){
    if(!canWrite()||removing)return;
    const generation=epoch,project=context;
    if(!await window.ask(`Remover a wave #${id} somente desta lista? A wave e seu histórico continuarão disponíveis em Migrações. Nenhuma transferência ou restore será alterado.`))return;
    if(!isCurrent(project)||generation!==epoch||removing)return;
    ++request;pending?.controller.abort();pending?.cleanup();pending=null;removing=id;draw();
    try{
      await window.api(`/api/waves/${id}/restore-monitor/dismiss${project?`?project_id=${encodeURIComponent(project)}`:''}`,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({confirmed:true})});
      if(!isCurrent(project)||generation!==epoch)return;
      ++request;pending?.controller.abort();pending?.cleanup();pending=null;
      // Remove only after acknowledgement; the subsequent read also fills
      // this page from the durable list. Other sessions see the same result.
      if(page)page={...page,items:page.items.filter(wave=>wave.wave_id!==id)};
      removing=null;draw();await load();
    }catch(_){
      if(!isCurrent(project)||generation!==epoch)return;
      removing=null;error='Não foi possível confirmar a remoção. Atualize o acompanhamento antes de tentar novamente.';draw();
    }
  }
  renderTransferQueue=function(value){
    const project=Number(value.project_id||0);
    if(project!==0)return;
    changeContext(project);
    queue=value;draw();void load();
  };
  document.addEventListener('raijin:auth-ready',draw);
  const style=document.createElement('style');
  style.textContent='.restore-monitor-dismiss{display:block;max-width:6rem;margin:.45rem auto 0;padding:.3rem .4rem;font-size:.72rem;white-space:normal}.restore-monitor-navigation{display:flex;align-items:center;justify-content:center;gap:.6rem;margin-top:.8rem}.restore-monitor-navigation button{font-size:.8rem;min-width:2.2rem}.restore-monitor-page{font-variant-numeric:tabular-nums}';
  document.head.append(style);
})();
