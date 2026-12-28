/* One paged response owns the history and actions, including opt-in published
   points. Cursor navigation never clears a confirmed page on read failure. */
(() => {
  const card = document.querySelector('#pipeline-history-card');
  const target = document.querySelector('#pipeline-history');
  if (!card || !target) return;
  const visible = () => document.querySelector('#view-migrations')?.classList.contains('active') ?? true;
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''),
    String(selectedSource || '')]);
  const copy = (key, values) => window.t(`migrationPipelineHistory.${key}`, values);
  const invalid = key => Object.assign(new Error(copy(key)), {historyKey:key});
  let localizePage=null, emptyNotice=null;
  const setNotice=key=>{
    const node=target.firstChild instanceof Text?target.firstChild:document.createTextNode('');
    if(!node.isConnected)target.prepend(node);
    emptyNotice={node,key};node.nodeValue=copy(key);
  };
  let shownContext = null,cursor='',desiredPage=0,confirmedPage=0,tokens=[''],nextCursor=null,busy=false,epoch=0,loadSequence=0,lastCounts=null;
  const previousCounts=data=>lastCounts?.key===context()&&lastCounts.cursor===data.requestedCursor?lastCounts.counts:null;
  let partialPending=false,partialTimer=null,partialDelay=60000,partialOwner=null;
  let failureTimer=null,failureDelay=5000,failureContext=null;
  const clearFailureTimer=()=>{window.clearTimeout(failureTimer);failureTimer=null};
  const scheduleFailureRetry=()=>{
    if(failureTimer!==null||!selectedSource)return;
    const key=context(),delay=failureDelay;failureContext=key;
    failureTimer=window.setTimeout(()=>{
      failureTimer=null;
      if(key!==context()||!selectedSource)return;
      if(document.hidden||!visible()){scheduleFailureRetry();return}
      failureDelay=Math.min(delay*2,300000);
      void load({background:true});
    },delay+50);
  };
  const clearPartialTimer=()=>{window.clearTimeout(partialTimer);partialTimer=null};
  const schedulePartialRetry=()=>{
    if(!partialPending||partialTimer!==null||!selectedSource)return;
    const key=context();
    partialTimer=window.setTimeout(()=>{
      partialTimer=null;
      if(!partialPending||key!==context()||!selectedSource)return;
      if(document.hidden||!visible()){schedulePartialRetry();return}
      partialDelay=Math.min(partialDelay*2,300000);
      void load({background:true}).finally(()=>{if(partialPending&&key===context())schedulePartialRetry()});
    },partialDelay);
  };
  const navigate=(value,number)=>{
    if(busy)return;
    partialPending=false;clearPartialTimer();clearFailureTimer();failureDelay=5000;
    cursor=value;desiredPage=number;++epoch;reader.reset();void load();
  };
  function navigation(){
    const previous=target.querySelector('[data-pipeline-previous]'),next=target.querySelector('[data-pipeline-next]');
    // Native disabling drops keyboard focus. While refreshing, keep valid
    // controls focusable; navigate() blocks both clicks and keyboard actions.
    for(const [button,unavailable] of [[previous,confirmedPage===0],[next,nextCursor==null]]){
      if(!button)continue;
      button.disabled=unavailable;
      if(busy&&!unavailable)button.setAttribute('aria-disabled','true');
      else button.removeAttribute('aria-disabled');
    }
    card.setAttribute('aria-busy',String(busy));
  }
  const reader = RaijinPanelReads.create({
    path: () => `/api/sources/${encodeURIComponent(selectedSource)}/pipeline-history?limit=20&operational=true${cursor?`&after=${encodeURIComponent(cursor)}`:''}`,
    target: '#pipeline-history', contextKey: context, visible, asyncPreparation: true, managedRead: true, autoRetry: false,
    errorMessage: error => error.historyKey ? copy(error.historyKey) : error.message,
    onResume: () => load({background:true}),
    onError: (error,{reading}={}) => {
      // A failed refresh supersedes the previous partial page's polling
      // policy. Keep its rows, but only retry if this failure is transient.
      partialPending=false;clearPartialTimer();partialDelay=60000;
      cursor=tokens[confirmedPage]||'';desiredPage=confirmedPage;
      const transient=reading&&error?.retryable!==false && error?.code!=='PROJECTION_PREPARATION_UNAVAILABLE'&&
        (error instanceof TypeError||error?.status===408||error?.status===429||error?.status>=500);
      if (shownContext !== context()) setNotice(transient?'retry':'failed');
      if(transient)scheduleFailureRetry();else {clearFailureTimer();failureContext=null;failureDelay=5000}
    },
    after: data => {
      // Also update the observation clock on identical responses, without
      // rebuilding the table or dating retained counts as newly received.
      const prior=previousCounts(data),counts=new Map(),observedAt=Date.now();
      for(const run of data.items){
        if(run.waves!=null)counts.set(run.id,{waves:run.waves,completed_waves:run.completed_waves,observedAt});
        else if(data.partial&&prior?.has(run.id))counts.set(run.id,prior.get(run.id));
      }
      lastCounts={key:context(),cursor:data.requestedCursor,counts};
      clearFailureTimer();failureDelay=5000;failureContext=null;
      const nextOwner=JSON.stringify([context(),data.requestedCursor,data.partial_reason]);
      if(!partialPending||nextOwner!==partialOwner){
        clearPartialTimer();partialDelay=60000;
      }
      partialOwner=nextOwner;
      partialPending=data.partial===true;
      if(partialPending){
        // Without a promoted route there may be no producer to finish this
        // source automatically. Recheck infrequently; do not present it as
        // an active job or amplify requests while waiting for coverage.
        if(data.partial_reason==='NOT_PROMOTED')partialDelay=300000;
        schedulePartialRetry();
      }
      else {clearPartialTimer();partialDelay=60000}
    },
    prepare: response => {
      const data=Array.isArray(response)?{source_id:Number(selectedSource),items:response,next_cursor:null,has_more:false}:response;
      if(!data||data.source_id!==Number(selectedSource)||!Array.isArray(data.items)
          ||!Array.isArray(response)&& (data.items.length>20||data.page_size!==20||typeof data.has_more!=='boolean'
            ||data.has_more!==(data.next_cursor!=null)
            ||data.has_more&&(!data.items.length||typeof data.next_cursor!=='string'
              ||!data.next_cursor.trim()||data.next_cursor.length>512
              // A refresh may legitimately repeat the next page, but not
              // point back to this page or any of its ancestors.
              ||tokens.some((token,index)=>index<=desiredPage&&token===data.next_cursor))))
        throw invalid('invalidPage');
      const runs=data.items;
      if (!Array.isArray(runs) || runs.some(run => !run || !Number.isSafeInteger(run.id) || run.id < 1)
          || new Set(runs.map(run => run.id)).size !== runs.length)
        throw invalid('invalidResponse');
      if(runs.some(run=>{
        if(data.partial && run.waves==null && run.completed_waves==null)return false;
        return !Number.isSafeInteger(run.waves)||run.waves<0||!Number.isSafeInteger(run.completed_waves)
          ||run.completed_waves<0||run.completed_waves>run.waves;
      }))throw invalid('invalidCounts');
      if(data.partial_counts!=null&&(!data.partial||!['CURRENT','UNAVAILABLE'].includes(data.partial_counts)
          ||data.partial_counts==='CURRENT'&&runs.some(run=>run.waves==null)
          ||data.partial_counts==='UNAVAILABLE'&&runs.some(run=>run.waves!=null||run.completed_waves!=null)))
        throw invalid('invalidCounts');
      return {...data,requestedCursor:cursor,requestedPage:desiredPage};
    },
    render: data => {
      const retained=new Map(),prior=previousCounts(data);
      const runs=data.items.map(run=>{
        if(run.waves!=null&&run.completed_waves!=null)return run;
        const previous=data.partial&&prior?.get(run.id);
        if(!previous)return run;
        retained.set(run.id,previous.observedAt);
        return {...run,waves:previous.waves,completed_waves:previous.completed_waves};
      });
      // Stage the table and its controls before committing the page or its cursor.
      const draft=document.createElement('div'), labels=[];
      const bind=(node,get,attribute)=>{
        labels.push(()=>{
          const label=get();
          if(attribute){
            if(node.getAttribute(attribute)!==label)node.setAttribute(attribute,label);
          }else if(node.textContent!==label)node.textContent=label;
        });
      };
      const bindKey=(node,key,values,attribute)=>bind(node,()=>copy(key,values?.()),attribute);
      draft.innerHTML = runs.length ? `<p class="hint">Registro persistente da criação e administração do pipeline dinâmico desta origem. Cada execução preserva suas waves, parâmetros e linha do tempo mesmo após a migração ser concluída.</p><table><thead><tr><th>Execução</th><th>Status</th><th>Waves</th><th>Planejamento</th><th>Restore</th><th>Estratégia</th><th>Criada</th><th>Concluída</th><th></th></tr></thead><tbody>${runs.map(run => `<tr data-pipeline-run-id="${run.id}"><td>${window.RaijinPriorityBadge?.wave(run)||''}#${run.id} <small>${escape(run.planner_version)}</small>${run.recovered_from_run_id ? `<br><small data-pipeline-recovered-from></small>` : ''}${run.successor_run_id ? `<br><small data-pipeline-successor></small>` : ''}</td><td>${pipelineHistoryStatus(run.status)}${run.restore_validation_wave_id ? `<br><small></small>` : ''}</td><td></td><td></td><td></td><td></td><td></td><td></td><td><button class="secondary" type="button" data-pipeline-flight-board="${run.id}">Ver bordo</button></td></tr>`).join('')}</tbody></table>` : '';
      for(const node of draft.querySelectorAll('p.hint,thead th,[data-pipeline-flight-board]')){
        const key=node.textContent||'Ações';
        bind(node,()=>window.t(key));
      }
      const rows = draft.querySelectorAll('tbody tr');
      runs.forEach((run, index) => {
        const row=rows[index],cells=row.cells;
        if(run.recovered_from_run_id)bindKey(row.querySelector('[data-pipeline-recovered-from]'),'recovered',()=>({id:run.recovered_from_run_id}));
        if(run.successor_run_id)bindKey(row.querySelector('[data-pipeline-successor]'),'successor',()=>({id:run.successor_run_id}));
        if(run.restore_validation_wave_id)bindKey(cells[1].lastElementChild,'isolated',()=>({id:run.restore_validation_wave_id}));
        const counts=document.createElement('span');cells[2].replaceChildren(counts);
        bind(counts,()=>[run.completed_waves,run.waves].map(value=>value==null?'—':fmt(value)).join(' / '));
        bind(cells[3],()=>[bytes(run.target_max_bytes),copy('automatic',{duration:duration(run.target_transfer_seconds)}),
          run.max_objects?copy('objects',{count:fmt(run.max_objects)}):null].filter(Boolean).join(' · '));
        bind(cells[4],()=>[run.restore_tier+' / '+duration(Number(run.restore_days||0)*86400),
          run.scheduled_restores?copy('scheduled'):null].filter(Boolean).join(' · '));
        bindKey(cells[5],run.transfer_strategy==='AS_OBJECTS_AVAILABLE'?'available':'allRestored');
        bind(cells[6],()=>flightBoardDate(run.created_at));bind(cells[7],()=>flightBoardDate(run.completed_at));
        if(retained.has(run.id)){
          const stamp=document.createElement('small'),at=new Date(retained.get(run.id));
          stamp.dataset.pipelineCountsObserved=at.toISOString();
          bindKey(stamp,'lastRead',()=>({date:at.toLocaleString(window.raijinLocale?.()||'pt-BR')}));
          rows[index].cells[2].append(document.createElement('br'),stamp);
        }
        const cell = rows[index].lastElementChild;
        cell.querySelector('[data-pipeline-flight-board]').onclick = () => showPipelineHistoryFlightBoard(run.id);
        if (!run.restore_validation_wave_id
            && (run.planner_version !== 'v5-import-list' || ['COMPLETED', 'HISTORICAL'].includes(run.status))) return;
        const button = document.createElement('button');
        button.type = 'button'; button.className = 'secondary'; button.dataset.requiredRole = 'OPERATOR';
        if (run.restore_validation_wave_id) {
          bindKey(button,'release');
          button.disabled = !run.restore_validation_can_release;
          button.dataset.pipelineValidationRunId = String(run.id);
          bindKey(button,run.restore_validation_can_release?'releaseHelp':'releasePending',null,'data-help');
          button.onclick = () => releasePipelineRestoreValidation(run.id, run.restore_validation_wave_id);
        } else {
          bindKey(button,'recover');
          button.dataset.pipelineRecoveryRunId = String(run.id);
          button.onclick = () => recoverImportPipeline(run.id);
        }
        cell.prepend(button);
      });
      if(data.partial){
        const retainedCounts=retained.size>0;
        const info=document.createElement('p');info.className='hint';
        bindKey(info,data.partial_counts==='CURRENT'?'currentCounts':data.partial_reason==='NOT_PROMOTED'
          ? (retainedCounts?'noCoverageRetained':'noCoverage'):(retainedCounts?'partialRetained':'partial'));
        draft.prepend(info);
      }
      if(data.read_model){
        const info=document.createElement('span');
        RaijinFreshness.update(info,data.read_model);
        draft.prepend(info);
      }
      if(runs.length||data.requestedPage){
        const nav=document.createElement('div');nav.className='pipeline-history-navigation';
        nav.style.cssText='display:flex;align-items:center;justify-content:center;gap:.6rem;margin-top:.8rem';
        nav.setAttribute('role','navigation');bindKey(nav,'navigation',null,'aria-label');
        const previous=document.createElement('button'),next=document.createElement('button'),label=document.createElement('span');
        previous.type=next.type='button';previous.className=next.className='secondary';
        previous.textContent='<';next.textContent='>';previous.dataset.pipelinePrevious='';next.dataset.pipelineNext='';
        bindKey(previous,'previous',null,'aria-label');bindKey(next,'next',null,'aria-label');
        bindKey(label,'page',()=>({page:data.requestedPage+1}));label.setAttribute('aria-live','polite');
        previous.onclick=()=>navigate(tokens[confirmedPage-1]||'',confirmedPage-1);
        next.onclick=()=>navigate(nextCursor,confirmedPage+1);
        nav.append(previous,label,next);draft.append(nav);
      }
      const applyLabels=()=>labels.forEach(apply=>apply());
      applyLabels();
      confirmedPage=data.requestedPage;cursor=data.requestedCursor;nextCursor=data.next_cursor??null;
      tokens=tokens.slice(0,confirmedPage+1);tokens[confirmedPage]=cursor;if(nextCursor)tokens[confirmedPage+1]=nextCursor;
      shownContext = context();
      card.classList.toggle('hidden', !runs.length&&!confirmedPage);
      card.dataset.sourceId = String(selectedSource);
      emptyNotice=null;
      localizePage=applyLabels;
      target.replaceChildren(...draft.childNodes);
      navigation();
    },
  });
  function changed() {
    reader.scopeChanged();
    if (shownContext !== context()) {
      ++epoch;cursor='';desiredPage=confirmedPage=0;tokens=[''];nextCursor=null;busy=false;
      shownContext = null; lastCounts=null;localizePage=null;emptyNotice=null;partialPending=false;clearPartialTimer();partialDelay=60000;
      if(failureContext!==context()){clearFailureTimer();failureDelay=5000;failureContext=null}
      card.classList.add('hidden');
      delete card.dataset.sourceId; target.textContent = '';
    }
  }
  for (const name of ['raijin:source-changed', 'raijin:project-changed'])
    document.addEventListener(name, changed);
  document.addEventListener('raijin:language-changed',()=>{
    reader.localizeNotices();
    localizePage?.();
    if(emptyNotice?.node.isConnected)emptyNotice.node.nodeValue=copy(emptyNotice.key);
  });
  function load(options){
    changed();
    if (!selectedSource) { reader.reset(); card.classList.add('hidden'); return Promise.resolve(false); }
    if(!visible())return Promise.resolve(false);
    // Show preparation/failure on the first read, but never blank a confirmed
    // table during refresh. Empty successful responses alone hide the card.
    if (shownContext !== context()) {
      card.classList.remove('hidden'); setNotice('loading');
    }
    busy=true;navigation();const generation=epoch,sequence=++loadSequence;
    return reader.load(options).finally(()=>{if(generation===epoch&&sequence===loadSequence){busy=false;navigation()}});
  }
  window.raijinRefreshPipelineHistory = load;
})();
