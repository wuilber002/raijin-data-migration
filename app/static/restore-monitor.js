/* Global Queue presentation acknowledgement, never wave deletion. */
(() => {
  const baseRender=renderTransferQueue;
  let context=null,queue=null,page=null,request=0,epoch=0,pending=null,removing=null,error='';
  let countBaseline=null,deltaTimer=null,tooltipOwner=null,initialRead=false;
  const deltaHistory=new Map(),deltaLifetime=10*60*1000,deltaStorageKey='raijin-wave-file-deltas-v1';
  const countFields=['total_files','restored_files','transferred_files','failed_files'];
  const countValue=value=>Number.isSafeInteger(value)&&value>=0?value:null;
  function saveDeltas(){try{sessionStorage.setItem(deltaStorageKey,JSON.stringify([...deltaHistory]))}catch(_){/* Storage may be disabled. */}}
  function restoreDeltas(){
    try{
      const raw=sessionStorage.getItem(deltaStorageKey);if(!raw||raw.length>1024*1024)return;
      const entries=JSON.parse(raw);if(!Array.isArray(entries)||entries.length>5000)return;
      for(const entry of entries){
        if(!Array.isArray(entry)||entry.length!==2||!Number.isSafeInteger(entry[0])||entry[0]<=0||!entry[1]||typeof entry[1]!=='object')continue;
        const fields={};
        for(const field of countFields){
          const item=entry[1][field];
          if(!item||!countValue(item.value)||!Number.isFinite(item.at)||item.at>Date.now()||Date.now()-item.at>=deltaLifetime)continue;
          const prior=Array.isArray(item.prior)?item.prior.slice(0,2).filter(countValue):[];
          fields[field]={value:item.value,at:item.at,prior};
        }
        if(Object.keys(fields).length)deltaHistory.set(entry[0],fields);
      }
    }catch(_){/* Ignore unavailable or malformed session data. */}
  }
  function pruneDeltas(now=Date.now()){
    let changed=false;
    for(const [id,fields] of deltaHistory){
      for(const field of Object.keys(fields))if(now-fields[field].at>=deltaLifetime){delete fields[field];changed=true;}
      if(!Object.keys(fields).length)deltaHistory.delete(id);
    }
    if(changed)saveDeltas();
  }
  function tooltipText(node){
    const [id,field]=node.dataset.deltaKey.split(':');
    const item=deltaHistory.get(Number(id))?.[field];
    const values=item?[item.value,...item.prior].join(', '):node.textContent;
    const seconds=Math.max(0,Math.floor((Date.now()-Number(node.dataset.deltaAt))/1000));
    const elapsed=seconds<60?`${seconds}s`:`${Math.floor(seconds/60)}m ${seconds%60}s`;
    return `${values} (Atualizado há ${elapsed})`;
  }
  const tooltip=document.createElement('div');tooltip.className='queue-delta-tooltip';tooltip.hidden=true;
  tooltip.id='queue-delta-tooltip';tooltip.setAttribute('role','tooltip');document.body.append(tooltip);
  function hideTooltip(){tooltipOwner=null;tooltip.hidden=true;}
  function updateDeltaDisplay(){
    pruneDeltas();
    document.querySelectorAll('#transfer-queue .queue-file-delta').forEach(node=>{
      const at=Number(node.dataset.deltaAt);
      if(!Number.isFinite(at)||Date.now()-at>=deltaLifetime){if(node===tooltipOwner)hideTooltip();node.remove();return;}
      const age=Date.now()-at;
      const freshness=age<120000?'fresh':age<=300000?'recent':'old';
      if(node.dataset.freshness!==freshness)node.dataset.freshness=freshness;
      node.setAttribute('aria-label',`${node.dataset.deltaLabel} · ${tooltipText(node)}`);
    });
    if(tooltipOwner){
      if(!tooltipOwner.isConnected)hideTooltip();
      else tooltip.textContent=tooltipText(tooltipOwner);
    }
    if(!deltaHistory.size){clearInterval(deltaTimer);deltaTimer=null;}
  }
  function showTooltip(node){
    tooltipOwner=node;tooltip.textContent=tooltipText(node);tooltip.hidden=false;
    const rect=node.getBoundingClientRect(),margin=8;
    tooltip.style.left=`${Math.max(margin,Math.min(rect.left,window.innerWidth-tooltip.offsetWidth-margin))}px`;
    tooltip.style.top=`${rect.top>=tooltip.offsetHeight+margin?rect.top-tooltip.offsetHeight-margin:rect.bottom+margin}px`;
  }
  document.addEventListener('mouseover',event=>{const node=event.target.closest?.('.queue-file-delta');if(node)showTooltip(node)});
  document.addEventListener('mouseout',event=>{const node=event.target.closest?.('.queue-file-delta');if(node&&!node.contains(event.relatedTarget))hideTooltip()});
  document.addEventListener('focusin',event=>{const node=event.target.closest?.('.queue-file-delta');if(node)showTooltip(node)});
  document.addEventListener('focusout',event=>{if(event.target===tooltipOwner)hideTooltip()});
  document.addEventListener('visibilitychange',()=>{if(!document.hidden)updateDeltaDisplay()});
  function updateCounts(result){
    // Compare only successive trustworthy observations of the same page.
    // Never turn a missing value, retained stale snapshot or page switch into
    // a fabricated increase. Memory is bounded by the five visible waves.
    pruneDeltas();
    if(result.read_model&&result.read_model.availability!=='AVAILABLE'){
      countBaseline=null;
      return result;
    }
    const previous=countBaseline?.page===result.page?countBaseline.rows:new Map();
    const next=new Map();let changed=false;
    const items=result.items.map(wave=>{
      const counts=Object.fromEntries(countFields.map(field=>[field,countValue(wave[field])]));
      const old=previous.get(wave.wave_id),deltas=deltaHistory.get(wave.wave_id)||{};
      if(old)for(const field of countFields){
        if(counts[field]!==null&&old[field]!==null){
          if(counts[field]>old[field]){
            const last=deltas[field];
            const prior=last?[last.value,...last.prior.slice(0,1)]:[];
            deltas[field]={value:counts[field]-old[field],at:Date.now(),prior};
            changed=true;
          }
        }
      }
      if(Object.keys(deltas).length)deltaHistory.set(wave.wave_id,deltas);else deltaHistory.delete(wave.wave_id);
      next.set(wave.wave_id,counts);
      return wave;
    });
    countBaseline={page:result.page,rows:next};
    if(changed)saveDeltas();
    if(deltaHistory.size&&!deltaTimer)deltaTimer=setInterval(updateDeltaDisplay,1000);
    return {...result,items};
  }
  const canWrite=()=>['ADMIN','OPERATOR'].includes(window.raijinConsoleRole);
  const selected=()=>0;
  const isCurrent=(project,token=request)=>token===request&&project===context&&project===selected();
  const scope=()=>context?`project_id=${encodeURIComponent(context)}&`:'';
  const url=number=>`/api/restore-monitor?${scope()}page=${number}&limit=5`;
  function changeContext(project){
    if(context===project)return;
    if(context!==null){deltaHistory.clear();saveDeltas();}
    context=project;queue=null;page=null;countBaseline=null;hideTooltip();++epoch;++request;
    pending?.controller.abort();pending?.cleanup();pending=null;removing=null;error='';
    // Invalidate on SELECTION, not on the next (potentially slow) queue read.
    // Never keep another project's waves visible under the new project filter.
    const target=document.querySelector('#transfer-queue');
    if(target){
      const note=document.createElement('p');note.className='hint';note.setAttribute('role','status');
      note.textContent='Carregando acompanhamento…';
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
  const counterIcons={
    restoring_waves:'<svg aria-hidden="true" viewBox="0 0 24 24" color="#fbbf24"><path d="M12 11V2m-3.5 3.5L12 2l3.5 3.5 M8 8.5 4 10l8 3.5 8-3.5-4-1.5 M4 10l-2.5 4 7.5 3 3-3.5 3 3.5 7.5-3-2.5-4 M4 15v4.5l8 3 8-3V15 M12 14v8"/></svg>',
    available_waves:'<svg aria-hidden="true" viewBox="0 0 24 24" color="#22d3ee"><path d="M3 7h18l-4-4m4 4-4 4M21 17H3l4 4m-4-4 4-4"/></svg>'
  };
  function drawCounters(heading){
    if(!heading)return;
    const en=window.raijinLocale?.()==='en-US';
    const group=document.createElement('div');
    group.className='monitor-wave-counts';
    const metrics=[
      ['restoring_waves',en?'Restoring':'Em restore',en?
        'Active waves (including partial restores) / configured global maximum. Scheduled waves are excluded. Raikou may release fewer slots.':
        'Waves em restore, inclusive parcial / máximo global configurado. Não inclui agendadas. O Raikou pode liberar menos vagas.'],
      ['available_waves',en?'Available':'Disponíveis',en?
        'Waves with files available for transfer or multipart resume. Files already copying or waiting for retry do not count. A wave may also be restoring.':
        'Waves com arquivos disponíveis para transferência ou retomada multipart. Não conta arquivos em cópia ou aguardando nova tentativa. Uma wave também pode estar em restore.']
    ];
    for(const [key,label,help] of metrics){
      const item=document.createElement('span'),count=document.createElement('b');
      const value=page?.[key];
      count.textContent=Number.isSafeInteger(value)&&value>=0&&value<=page.total_items?
        value.toLocaleString(en?'en-US':'pt-BR'):'—';
      if(key==='restoring_waves' && count.textContent!=='—'){
        const maximum=page.restore_max_slots;
        count.textContent+='/'+(Number.isSafeInteger(maximum)&&maximum>0?maximum:'—');
      }
      item.className='monitor-wave-count';
      item.tabIndex=0;
      item.dataset.popupText=label+': '+help;
      item.setAttribute('role','img');
      item.setAttribute('aria-label',label+': '+count.textContent+'. '+help);
      item.innerHTML=counterIcons[key];
      item.append(count);
      group.append(item);
    }
    heading.querySelector('.monitor-wave-counts')?.remove();
    heading.firstElementChild?.after(group);
  }
  function draw(){
    if(!isCurrent(context))return;
    const target=document.querySelector('#transfer-queue');
    const focused=target?.contains(document.activeElement)?document.activeElement:null;
    const focusKeys=focused?['id','data-restore-monitor-dismiss','onclick','aria-label','data-delta-key']
      .filter(name=>focused.hasAttribute(name)).map(name=>[name,focused.getAttribute(name)]):[];
    const scrolls=[...(target?.querySelectorAll('.queue-table-wrap')||[])].map(node=>[node.scrollLeft,node.scrollTop]);
    const tooltipKey=tooltipOwner?.dataset.deltaKey,restoreFocus=tooltipOwner===document.activeElement;
    pruneDeltas();hideTooltip();
    if(!queue&&!initialRead){
      const note=document.querySelector('#transfer-queue>[role=status],#transfer-queue>[role=alert]');
      if(note){
        note.className=error?'warning':'hint';note.setAttribute('role',error?'alert':'status');
        note.textContent=error||'Carregando acompanhamento…';
      }
      return;
    }
    const live=new Map((queue?.waves||[]).map(wave=>[wave.wave_id,wave]));
    const items=(page?.items||[]).map(wave=>{
      const current=live.get(wave.wave_id),same=current?.status===wave.status;
      const transferClock=['TRANSFERRING','TRANSFER_DRAINING','RESTORE_DRAINING','RESTORED'].includes(wave.status);
      // Keep richer task clocks only for the SAME state. Never let an older
      // queue response overwrite totals/status or revive a completed clock.
      return {...current,...wave,_file_deltas:deltaHistory.get(wave.wave_id)||{},
        operational_state:same?(current.operational_state||wave.status):wave.operational_state,
        operational_state_since:transferClock?wave.operational_state_since:(same&&wave.status!=='COMPLETED'?current.operational_state_since:null),
        operational_state_elapsed_seconds:transferClock?null:(same&&wave.status!=='COMPLETED'?current.operational_state_elapsed_seconds:null),
        state_history:same?current.state_history:[],
        restore:{...wave.restore,...(same?current.restore:{})}};
    });
    if(queue)baseRender({...queue,waves:items,planned_lookahead:[],restore_monitor:true});
    else {
      window.raijinRenderMonitorOnly(items);
      showLaneStatus();
    }
    updateDeltaDisplay();
    if(tooltipKey){
      const replacement=[...document.querySelectorAll('#transfer-queue .queue-file-delta')].find(node=>node.dataset.deltaKey===tooltipKey);
      if(replacement){if(restoreFocus)replacement.focus({preventScroll:true});showTooltip(replacement);}
    }
    const panel=document.querySelector('#transfer-queue .restore-operation');if(!panel)return;
    panel.dataset.projectId=String(context);
    const heading=panel.querySelector('.queue-panel-heading .hint');
    drawCounters(heading?.closest('.queue-panel-heading'));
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
    if(focused&&focusKeys.length){
      [...target.querySelectorAll(focused.tagName)].find(node=>
        focusKeys.every(([name,value])=>node.getAttribute(name)===value))?.focus({preventScroll:true});
    }
    [...target.querySelectorAll('.queue-table-wrap')].forEach((node,index)=>{
      if(scrolls[index])[node.scrollLeft,node.scrollTop]=scrolls[index];
    });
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
        try{return await window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true,globalRead:true,visible,visibilityTarget:queueView})}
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
    finally{
      cleanup();
      if(token===request){
        const followUp=pending?.dirty;
        pending=null;draw();
        if(followUp)void load();
      }
    }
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
  function showLaneStatus(){
    if(queue)return;
    const status=document.querySelector('#transfer-queue .lane-operation [role=status]');
    if(!status)return;
    const failed=document.querySelector('[data-panel-read-error="#transfer-queue"]');
    status.textContent=window.raijinLocale?.()==='en-US'
      ? (failed?'Transfer data unavailable.':'Waiting for transfer data…')
      : (failed?'Dados da transferência indisponíveis.':'Aguardando dados da transferência…');
  }
  window.raijinRestoreLaneUnavailable=showLaneStatus;
  window.raijinStartRestoreMonitor=()=>{
    if(queue||initialRead)return;
    changeContext(selected());
    initialRead=true;
    void load();
  };
  window.raijinRefreshRestoreMonitor=({publication=false,afterLane=false}={})=>{
    if(!isCurrent(context)||removing)return false;
    if(afterLane&&initialRead){
      initialRead=false;
      if(page||pending)return false;
    }
    if(pending){
      if(publication)pending.dirty=true;
      return false;
    }
    void load();
    return true;
  };
  renderTransferQueue=function(value,{refreshMonitor=true}={}){
    const project=Number(value.project_id||0);
    if(project!==0)return;
    changeContext(project);
    queue=value;draw();if(refreshMonitor){initialRead=false;void load();}
  };
  window.raijinMonitorWave=id=>page?.items?.find(item=>item.wave_id===id);
  document.addEventListener('raijin:auth-ready',draw);
  restoreDeltas();if(deltaHistory.size)deltaTimer=setInterval(updateDeltaDisplay,1000);
  const style=document.createElement('style');
  style.textContent='.restore-monitor-dismiss{display:block;max-width:6rem;margin:.45rem auto 0;padding:.3rem .4rem;font-size:.72rem;white-space:normal}.restore-monitor-navigation{display:flex;align-items:center;justify-content:center;gap:.6rem;margin-top:.8rem}.restore-monitor-navigation button{font-size:.8rem;min-width:2.2rem}.restore-monitor-page{font-variant-numeric:tabular-nums}.queue-delta-tooltip{position:fixed;z-index:1000;padding:.35rem .55rem;background:#020617;color:#e7eefb;border:1px solid #64748b;border-radius:5px;font-size:.75rem;white-space:nowrap;pointer-events:none}.queue-delta-tooltip[hidden]{display:none}';
  document.head.append(style);
})();
