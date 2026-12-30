/* Global Queue presentation acknowledgement, never wave deletion. */
(() => {
  const baseRender=renderTransferQueue;
  const pageSize=5;
  let pager=null;
  let context=null,queue=null,page=null,request=0,epoch=0,pending=null,removing=null,confirming=null,error='';
  const locale=()=>window.raijinLocale?.()||'pt-BR';
  const defaults={
    "removalConfirming": "Waiting for confirmation. No removal has been requested.",
    "removalBusy": "Wait for the current removal request to finish.",
    "removalRole": "Operator or administrator access is required.",
    "laneWaiting": "Waiting for transfer data…",
    "laneUnavailable": "Transfer data unavailable.",
    "snapshotPreparing": "Persisted historical monitoring is being prepared or is incompatible; no calculation was started by this read.",
    "snapshotIncompatible": "Persisted historical monitoring is incompatible; an administrator must review it.",
    "counterRestoring": "Restoring",
    "counterAvailable": "Available",
    "counterRestoringHelp": "Active waves (including partial restores) / configured global maximum. Scheduled waves are excluded. Raikou may release fewer slots.",
    "counterAvailableHelp": "Waves with files available for transfer or multipart resume. Files already copying or waiting for retry do not count. A wave may also be restoring.",
    "counterPopup": "{{label}}: {{help}}",
    "counterAccessible": "{{label}}: {{count}}. {{help}}",
    "loaded": "{{count}} wave(s) being monitored",
    "loading": "Loading wave monitoring…",
    "stale": "Outdated consolidated data",
    "consolidated": "Consolidated data",
    "empty": "No waves pending removal on this page.",
    "unavailable": "Wave monitoring is currently unavailable.",
    "remove": "Remove from list",
    "removeWave": "Remove wave #{{id}} from this list only",
    "removing": "Removing…",
    "removalHelp": "Removes this completed wave from monitoring only. The wave, files, and history are retained.",
    "previous": "Previous page",
    "next": "Next page",
    "navigation": "Wave monitoring pages",
    "expiryTitle": "Restore expiration",
    "expiryUntimed": "Intelligent-Tiering: no temporary expiration.",
    "expiryUnknown": "Restore expiration is not confirmed yet.",
    "expiryRemaining": "First expiration: in {{duration}}",
    "expiryReached": "Restore expiration deadline reached.",
    "unknown": "Not available",
    "linkProject": "Project: {{name}}",
    "linkSource": "Source: {{name}}",
    "linkWave": "Wave: ({{id}}) {{name}}",
    "linkAction": "#{{id}}: {{name}} — View restore monitoring",
    "historyTitle": "Wave history",
    "historySummary": "Observed states and total time in each stage.",
    "historyRefresh": "The current state is updated whenever the queue is read.",
    "historyCurrent": "Current state",
    "historyUnavailable": "History is not yet available.",
    "noStartEstimate": "No estimate",
    "remainingTime": "{{duration}} remaining",
    "awaitingRelease": "0s · awaiting release",
    "elapsedTime": "Elapsed: {{duration}}",
    "scheduledStartHelp": "Expected start: {{date}}. Execution depends on pipeline release and capacity.",
    "noStartEstimateHelp": "No scheduled start has been recorded.",
    "restoreRequestedHelp": "Restore requested at {{date}}.",
    "stateSinceHelp": "State active since {{date}}.",
    "noStartHelp": "Start time is not yet available.",
    "filesValue": "Files: {{value}}",
    "sizeValue": "Size: {{value}}",
    "latestIncrease": "Latest observed increase: {{count}} file(s)",
    "columnWaveHelp": "Identifies the wave by ID. Hover over or focus the ID to see its full name, or select it to open restore monitoring.",
    "columnTotalsHelp": "First line: file count. Second line: total wave size. The file and disk icons identify the same order in every column.",
    "columnRestoreHelp": "Files available to copy, including those already transferring or delivered. This does not count requests accepted by AWS. First line: file count; second line: size.",
    "columnTransferHelp": "Files delivered and confirmed in OCI. Does not include bytes from copies in progress. First line: file count; second line: size.",
    "columnFailureHelp": "Files currently in the FAILED state and their total size. This does not include earlier attempts or raw AWS Batch failures. First line: file count; second line: size. A dash means the statistic is unavailable.",
    "columnProgressHelp": "Delivery confirmed in OCI as a share of the wave total: files on the first line, bytes on the second. Bytes from copies in progress are excluded.",
    "updated": "{{values}} (Updated {{elapsed}} ago)",
    "sortHelp": "Waves with files ready to transfer or already copying come first, starting with the nearest restore expiration. Waves without a known deadline follow. Next: other active waves, scheduled waves, completed or verified waves, then paused, failed or blocked waves with prior processing. Ties are sorted by ascending wave ID. Superseded waves remain in Migrations history only.",
    "readFailed": "Could not refresh wave monitoring. The list may be outdated; wait for the next refresh.",
    "removalFailed": "Could not confirm removal. Refresh wave monitoring before trying again.",
    "confirm": "Remove wave #{{id}} from this list only? The wave and its history will remain in Migrations. No transfers or restores will change.",
    "slow": "Wave monitoring is taking longer than usual. Data will appear when available.",
    "waiting": "Wave monitoring is still pending. Data will appear when available.",
  };
  const copy=(key,values={})=>{
    const full='restoreMonitor.'+key,translated=window.t?.(full,values);
    if(translated&&translated!==full)return translated;
    const template=Object.hasOwn(defaults,key)?defaults[key]:String(key);
    return template.replace(/{{(\w+)}}/g,(_,name)=>String(values[name]??''));
  };
  const number=value=>new Intl.NumberFormat(locale()).format(value);
  const snapshotErrors=new Map([
    ['Acompanhamento histórico persistido em preparação ou incompatível; nenhum cálculo foi iniciado pela leitura.','snapshotPreparing'],
    ['Acompanhamento histórico persistido incompatível; necessária revisão administrativa.','snapshotIncompatible'],
  ]);
  const errorText=()=>{
    const key=snapshotErrors.get(error)||(['readFailed','removalFailed'].includes(error)?error:null);
    return key?copy(key):error;
  };
  const readError=failure=>failure?.status===503&&failure.message?String(failure.message):'readFailed';
  function localize(){
    draw();
    for(const note of document.querySelectorAll('[data-restore-monitor-progress]'))
      note.textContent=copy(note.dataset.restoreMonitorProgress);
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize,()=>{});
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
    const values=item?[item.value,...item.prior].map(number).join(', '):node.textContent;
    const seconds=Math.max(0,Math.floor((Date.now()-Number(node.dataset.deltaAt))/1000));
    const elapsed=seconds<60?`${number(seconds)}s`:`${number(Math.floor(seconds/60))}m ${number(seconds%60)}s`;
    return copy('updated',{values,elapsed});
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
      else {tooltip.textContent=tooltipText(tooltipOwner);positionTooltip(tooltipOwner);}
    }
    if(!deltaHistory.size){clearInterval(deltaTimer);deltaTimer=null;}
  }
  function positionTooltip(node){
    const rect=node.getBoundingClientRect(),margin=8;
    tooltip.style.left=`${Math.max(margin,Math.min(rect.left,window.innerWidth-tooltip.offsetWidth-margin))}px`;
    const top=rect.top>=tooltip.offsetHeight+margin?rect.top-tooltip.offsetHeight-margin:rect.bottom+margin;
    tooltip.style.top=`${Math.max(margin,Math.min(top,window.innerHeight-tooltip.offsetHeight-margin))}px`;
  }
  function showTooltip(node){
    tooltipOwner=node;tooltip.textContent=tooltipText(node);tooltip.hidden=false;
    positionTooltip(node);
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
  const url=number=>`/api/restore-monitor?${scope()}page=${number}&limit=${pageSize}`;
  function changeContext(project){
    if(context===project)return;
    pager?.destroy();pager=null;
    if(context!==null){deltaHistory.clear();saveDeltas();}
    context=project;queue=null;page=null;countBaseline=null;hideTooltip();++epoch;++request;
    pending?.controller.abort();pending?.cleanup();pending=null;removing=null;confirming=null;error='';
    // Invalidate on SELECTION, not on the next (potentially slow) queue read.
    // Never keep another project's waves visible under the new project filter.
    const target=document.querySelector('#transfer-queue');
    if(target){
      const note=document.createElement('p');note.className='hint';note.setAttribute('role','status');
      note.textContent=copy('loading');
      target.replaceChildren(note);
    }
  }
  function validPage(value,project,number){
    const integer=Number.isSafeInteger;
    return value&&Object.hasOwn(value,'project_id')&&(value.project_id??0)===project
      &&Array.isArray(value.items)&&integer(value.total_items)&&value.total_items>=0
      &&integer(value.page)&&value.page>=1&&integer(value.total_pages)
      &&value.total_pages===Math.max(1,Math.ceil(value.total_items/pageSize))
      &&value.page===Math.min(number,value.total_pages)
      &&value.items.length===Math.min(pageSize,Math.max(0,value.total_items-(value.page-1)*pageSize))
      &&value.items.every(wave=>wave&&integer(wave.wave_id)&&wave.wave_id>0)
      &&new Set(value.items.map(wave=>wave.wave_id)).size===value.items.length;
  }
  const counterIcons={
    restoring_waves:'<svg aria-hidden="true" viewBox="0 0 24 24" color="#fbbf24"><path d="M12 11V2m-3.5 3.5L12 2l3.5 3.5 M8 8.5 4 10l8 3.5 8-3.5-4-1.5 M4 10l-2.5 4 7.5 3 3-3.5 3 3.5 7.5-3-2.5-4 M4 15v4.5l8 3 8-3V15 M12 14v8"/></svg>',
    available_waves:'<svg aria-hidden="true" viewBox="0 0 24 24" color="#22d3ee"><path d="M3 7h18l-4-4m4 4-4 4M21 17H3l4 4m-4-4 4-4"/></svg>'
  };
  function drawCounters(heading,retained){
    if(!heading)return;
    const group=retained||document.createElement('div');
    group.className='monitor-wave-counts';
    const metrics=[
      ['restoring_waves','counterRestoring','counterRestoringHelp'],
      ['available_waves','counterAvailable','counterAvailableHelp'],
    ];
    metrics.forEach(([key,labelKey,helpKey],index)=>{
      let item=group.querySelector('[data-restore-monitor-counter="'+key+'"]');
      if(!item){
        item=document.createElement('span');item.className='monitor-wave-count';
        item.dataset.restoreMonitorCounter=key;item.tabIndex=0;item.setAttribute('role','img');
        item.innerHTML=counterIcons[key];item.append(document.createElement('b'));
      }
      item.dataset.livePopup='';
      const count=item.querySelector('b'),value=page?.[key],label=copy(labelKey),help=copy(helpKey);
      let text=Number.isSafeInteger(value)&&value>=0&&value<=page.total_items?number(value):'—';
      if(key==='restoring_waves'&&text!=='—'){
        const maximum=page.restore_max_slots;
        text+='/'+(Number.isSafeInteger(maximum)&&maximum>0?number(maximum):'—');
      }
      if(count.textContent!==text)count.textContent=text;
      item.dataset.popupText=copy('counterPopup',{label,help});
      item.setAttribute('aria-label',copy('counterAccessible',{label,count:text,help}));
      if(group.children[index]!==item)group.insertBefore(item,group.children[index]||null);
    });
    const previous=heading.querySelector('.monitor-wave-counts');
    if(previous&&previous!==group)previous.remove();
    if(group.parentElement!==heading)heading.firstElementChild?.after(group);
  }
  function draw(){
    if(!isCurrent(context))return;
    const target=document.querySelector('#transfer-queue');
    const focused=target?.contains(document.activeElement)?document.activeElement:null;
    const counters=target?.querySelector('.monitor-wave-counts');
    const publication=target?.querySelector('.restore-monitor-publication');
    const focusKeys=focused?['id','data-restore-monitor-dismiss','onclick','data-page-action','data-delta-key','data-expiry-wave','data-restore-monitor-counter','data-restore-monitor-publication']
      .filter(name=>focused.hasAttribute(name)).map(name=>[name,focused.getAttribute(name)]):[];
    const scrolls=[...(target?.querySelectorAll('.queue-table-wrap')||[])].map(node=>[node.scrollLeft,node.scrollTop]);
    const tooltipKey=tooltipOwner?.dataset.deltaKey,restoreFocus=tooltipOwner===document.activeElement;
    pruneDeltas();hideTooltip();
    if(!queue&&!initialRead){
      const note=document.querySelector('#transfer-queue>[role=status],#transfer-queue>[role=alert]');
      if(note){
        window.raijinExplicitLocale?.(note);
        note.className=error?'warning':'hint';note.setAttribute('role',error?'alert':'status');
        note.textContent=errorText()||copy('loading');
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
    // The queue renderer replaces the whole table, including its controls.
    pager?.destroy();pager=null;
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
    window.RaijinWaveOverview?.bind(panel.querySelector('#monitor-overview-open'));
    panel.dataset.projectId=String(context);
    const heading=panel.querySelector('.queue-panel-heading .hint');
    drawCounters(heading?.closest('.queue-panel-heading'),counters);
    if(heading)heading.textContent=page?copy('loaded',{count:page.total_items.toLocaleString(locale())}):copy('loading');
    panel.setAttribute('aria-busy',String(Boolean(pending||removing)));
    const help=panel.querySelector('h3 .help');
    if(help)help.dataset.help=copy('sortHelp');
    if(page?.read_model){
      const info=publication||document.createElement('span');info.className='restore-monitor-publication';
      info.dataset.restoreMonitorPublication='';
      RaijinFreshness.update(info,page.read_model);
      if(info.classList.contains('help')&&heading)heading.append(info);
      else panel.querySelector('.queue-panel-heading')?.after(info);
    }
    if(!items.length&&page){const empty=panel.querySelector('td[colspan]');if(empty)empty.textContent=copy('empty');}
    if(!page){const empty=panel.querySelector('td[colspan]');if(empty)empty.textContent=error?copy('unavailable'):copy('loading');}
    for(const link of panel.querySelectorAll('.queue-wave-link')){
      const id=Number(link.getAttribute('onclick')?.match(/showQueuedRestore\((\d+)\)/)?.[1]);
      const wave=items.find(item=>item.wave_id===id);
      if(wave?.status!=='COMPLETED'||!wave.can_dismiss)continue;
      const button=document.createElement('button');button.type='button';button.className='secondary restore-monitor-dismiss';
      button.innerHTML='<svg viewBox="0 0 24 24" aria-hidden="true" focusable="false" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="m3 3 18 18M10.6 10.6a2 2 0 0 0 2.8 2.8M9.9 5.3A10.7 10.7 0 0 1 12 5c6 0 10 7 10 7a17.3 17.3 0 0 1-3.1 3.8M6.3 6.3A18.1 18.1 0 0 0 2 12s4 7 10 7a10.8 10.8 0 0 0 5.7-1.7"/></svg>';
      button.dataset.restoreMonitorDismiss=String(id);
      button.setAttribute('aria-label',copy('removeWave',{id}));
      button.setAttribute('aria-busy',String(removing===id));
      button.disabled=!canWrite()||Boolean(removing||confirming);button.dataset.requiredRole='OPERATOR';
      button.dataset.help=copy('removalHelp');
      const help=!canWrite()?'removalRole':removing?'removalBusy':confirming?'removalConfirming':'removalHelp';
      window.RaijinButtonTooltips?.set(button,{title:copy(removing===id?'removing':'remove'),description:copy(help)});
      // Keep the action out of table sizing; the existing ID retains its position.
      const identity=document.createElement('span');identity.className='restore-monitor-wave-action';
      link.replaceWith(identity);identity.append(link,button);
      button.addEventListener('click',()=>void dismiss(id));
    }
    const viewport=panel.querySelector('.queue-table-wrap');
    window.RaijinWaveHealth?.paint();
    // Keep empty slots purely presentational, including during refresh or dismissal.
    const body=viewport?.querySelector('.queue-restore-statistics tbody');
    if(body){
      viewport.classList.add('raijin-list-viewport');
      viewport.style.setProperty('--monitor-slots',pageSize);
      const columns=body.closest('table').tHead.rows[0].cells.length;
      while(body.rows.length<pageSize){
        const slot=body.insertRow();
        slot.setAttribute('aria-hidden','true');
        slot.insertCell().colSpan=columns;
      }
    }
    if(viewport&&page){
      pager=RaijinListPagination.mount(viewport,{
        id:'restore-monitor',className:'restore-monitor-navigation',onRequest:load,
      });
      pager.update({number:page.page,pages:page.total_pages,disabled:Boolean(pending||removing)});
      const nav=viewport.nextElementSibling;
      nav.setAttribute('aria-label',copy('navigation'));
      nav.querySelector('.raijin-page-number').classList.add('restore-monitor-page');
    }
    if(error){const note=document.createElement('p');note.className='warning';note.setAttribute('role','alert');
      window.raijinExplicitLocale?.(note);note.textContent=errorText();panel.append(note);}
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
      note.dataset.restoreMonitorProgress=text;note.textContent=copy(text);
    };
    const slow=setTimeout(()=>warn('slow'),120000);
    const waiting=setTimeout(()=>warn('waiting'),300000);
    const cleanup=()=>{clearTimeout(slow);clearTimeout(waiting);note?.remove()};
    pending={path,controller,cleanup};draw();
    try{
      const queueView=document.querySelector('#view-queue');
      const visible=()=>!queueView||queueView.classList.contains('active');
      const read=async()=>{
        try{return await window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true,globalRead:true,visible,visibilityTarget:queueView})}
        catch(failure){
          if(isCurrent(project,token)&&!controller.signal.aborted){
            error=readError(failure);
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
    }catch(failure){if(isCurrent(project,token))error=readError(failure);}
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
    if(!canWrite()||removing||confirming)return;
    const generation=epoch,project=context,owner={id};
    const returnFocus=document.activeElement?.getAttribute('data-restore-monitor-dismiss')===String(id);
    confirming=owner;draw();
    let accepted=false;
    try{
      accepted=await window.confirmLocalizedAction(()=>({message:copy('confirm',{id}),confirmLabel:copy('remove')}),false);
    }catch(_){if(isCurrent(project)&&generation===epoch)error='removalFailed';}
    finally{
      if(confirming===owner)confirming=null;
      if(isCurrent(project)&&generation===epoch)draw();
    }
    if(!accepted){
      const view=document.querySelector('#view-queue');
      if(returnFocus&&isCurrent(project)&&generation===epoch&&(!view||view.classList.contains('active'))&&
        !document.querySelector('.modal:not(.hidden)')){
        const button=document.querySelector('[data-restore-monitor-dismiss="'+id+'"]');
        if(button&&!button.disabled)button.focus({preventScroll:true});
      }
      return;
    }
    if(!canWrite()||!isCurrent(project)||generation!==epoch||removing)return;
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
      removing=null;error='removalFailed';draw();
    }
  }
  function showLaneStatus(){
    if(queue)return;
    const status=document.querySelector('#transfer-queue .lane-operation [role=status]');
    if(!status)return;
    const failed=document.querySelector('[data-panel-read-error="#transfer-queue"]');
    window.raijinExplicitLocale?.(status);
    status.textContent=copy(failed?'laneUnavailable':'laneWaiting');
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
  style.textContent=`
    .restore-monitor-wave-action{position:relative;display:block;width:max-content;max-width:100%}
    .restore-operation button.restore-monitor-dismiss{
      position:absolute;inset-inline-start:calc(100% + 4px);top:50%;transform:translateY(-50%);
      display:inline-flex;align-items:center;justify-content:center;box-sizing:border-box;
      width:24px;min-width:24px;max-width:24px;height:24px;min-height:24px;max-height:24px;
      margin:0;padding:0;border:1px solid #475569;border-radius:4px;background:#111e32;color:#93c5fd;
      line-height:1;vertical-align:middle;white-space:nowrap;cursor:pointer
    }
    .restore-operation button.restore-monitor-dismiss svg{display:block;width:16px;height:16px;pointer-events:none}
    .restore-operation button.restore-monitor-dismiss:not(:disabled):hover{border-color:#22d3ee;background:#152d42;color:#67e8f9}
    .restore-operation button.restore-monitor-dismiss:focus-visible{outline:2px solid #67e8f9;outline-offset:2px}
    .restore-operation button.restore-monitor-dismiss:disabled{opacity:.5;cursor:not-allowed}
    .restore-monitor-navigation{margin-bottom:0}
    .queue-delta-tooltip{position:fixed;z-index:1000;padding:.35rem .55rem;background:#020617;color:#e7eefb;border:1px solid #64748b;border-radius:5px;font-size:.75rem;width:max-content;max-width:calc(100vw - 16px);white-space:normal;overflow-wrap:anywhere;pointer-events:none}
    .queue-delta-tooltip[hidden]{display:none}`;
  document.head.append(style);
})();
