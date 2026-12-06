/* Durable, project-scoped presentation acknowledgement, never wave deletion. */
(() => {
  const baseRender=renderTransferQueue;
  let context=null,queue=null,page=null,offsets=[0],index=0,request=0,pending=null,error='';
  const canWrite=()=>['ADMIN','OPERATOR'].includes(window.raijinConsoleRole);
  const scope=()=>context?`project_id=${encodeURIComponent(context)}&`:'';
  const url=()=>`/api/restore-monitor?${scope()}after_id=${offsets[index]}&limit=25`;
  function draw(){
    if(!queue)return;
    const live=new Map((queue.waves||[]).map(wave=>[wave.wave_id,wave]));
    const items=(page?.items||[]).map(wave=>{
      const current=live.get(wave.wave_id),same=current?.status===wave.status;
      // Keep richer task clocks only for the SAME state. Never let an older
      // queue response overwrite totals/status or revive a completed clock.
      return {...current,...wave,
        operational_state:same?(current.operational_state||wave.status):wave.operational_state,
        operational_state_since:same&&wave.status!=='COMPLETED'?current.operational_state_since:null,
        operational_state_elapsed_seconds:same&&wave.status!=='COMPLETED'?current.operational_state_elapsed_seconds:null,
        state_history:same?current.state_history:[],
        restore:{...wave.restore,...(same?current.restore:{})}};
    });
    baseRender({...queue,waves:items,planned_lookahead:[],restore_monitor:true});
    const panel=document.querySelector('#transfer-queue .restore-operation');if(!panel)return;
    const heading=panel.querySelector('.queue-panel-heading .hint');
    if(heading)heading.textContent=page?`Página ${index+1} · ${items.length} wave(s) · ${items.filter(w=>w.status==='COMPLETED').length} concluída(s)`:'Carregando todas as waves do acompanhamento…';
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
      button.disabled=!canWrite();button.dataset.requiredRole='OPERATOR';
      button.dataset.help='Retira esta wave concluída somente do acompanhamento. A wave, os arquivos e o histórico são preservados.';
      button.addEventListener('click',()=>void dismiss(id,button));link.parentElement.append(button);
    }
    const nav=document.createElement('div');nav.className='restore-monitor-navigation';
    const previous=document.createElement('button'),next=document.createElement('button');
    previous.type=next.type='button';previous.className=next.className='secondary';
    previous.textContent='Página anterior';next.textContent='Próxima página';
    previous.disabled=index===0||Boolean(pending);next.disabled=page?.next_after_id==null||Boolean(pending);
    previous.addEventListener('click',()=>{if(index){index--;page=null;void load();}});
    next.addEventListener('click',()=>{if(page?.next_after_id!=null){offsets[++index]=page.next_after_id;offsets.length=index+1;page=null;void load();}});
    nav.append(previous,next);panel.append(nav);
    if(error){const note=document.createElement('p');note.className='warning';note.setAttribute('role','alert');note.textContent=error;panel.append(note);}
  }
  async function load(){
    if(pending)return;
    const token=++request,project=context,path=url(),controller=new AbortController();
    pending={path,controller};draw();
    try{
      const result=await window.api(path,{signal:controller.signal});
      if(token!==request||project!==context)return;
      page=result;error='';
    }catch(failure){if(token===request)error=failure.status===503?failure.message:
      'Não foi possível atualizar o acompanhamento. A lista pode estar desatualizada; aguarde a próxima atualização.';}
    finally{if(token===request){pending=null;draw();}}
  }
  async function dismiss(id,button){
    if(!canWrite())return;
    const token=request,project=context;
    if(!await window.ask(`Remover a wave #${id} somente desta lista? A wave e seu histórico continuarão disponíveis em Migrações. Nenhuma transferência ou restore será alterado.`))return;
    if(project!==context||token!==request)return;
    button.disabled=true;button.textContent='Removendo…';
    try{
      await window.api(`/api/waves/${id}/restore-monitor/dismiss${project?`?project_id=${encodeURIComponent(project)}`:''}`,
        {method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({confirmed:true})});
      if(project!==context)return;
      ++request;pending?.controller.abort();pending=null;
      // Remove only after acknowledgement; the subsequent read also fills
      // this page from the durable list. Other sessions see the same result.
      if(page)page={...page,items:page.items.filter(wave=>wave.wave_id!==id)};
      draw();await load();
    }catch(_){
      if(project!==context)return;
      error='Não foi possível confirmar a remoção. Atualize o acompanhamento antes de tentar novamente.';draw();
    }
  }
  renderTransferQueue=function(value){
    const project=Number(value.project_id||0);
    if(window.raijinSelectedProjectId!=null&&project!==Number(window.raijinSelectedProjectId||0))return;
    if(context!==project){context=project;page=null;offsets=[0];index=0;++request;pending?.controller.abort();pending=null;error='';}
    queue=value;draw();void load();
  };
  document.addEventListener('raijin:auth-ready',draw);
  const style=document.createElement('style');
  style.textContent='.restore-monitor-dismiss{display:block;margin:.45rem auto 0;padding:.3rem .4rem;font-size:.72rem;white-space:normal}.restore-monitor-navigation{display:flex;justify-content:space-between;gap:.6rem;margin-top:.8rem}.restore-monitor-navigation button{font-size:.8rem}';
  document.head.append(style);
})();
