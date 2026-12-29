/* One response owns each evidence table and its task links. Explicit reads
   share the existing coordinator; closing/navigating invalidates old work. */
(() => {
  const target=document.querySelector('#observability-details');
  if(!target)return;
  const taskIndicators=new Set(['failed_tasks','retrying_tasks','repeated_failures']);
  const identity=value=>Number.isSafeInteger(value)&&value>0;
  const count=value=>Number.isSafeInteger(value)&&value>=0;
  let selection=null,taskId=null,visit=0,open=false,returnFocus=null,renderedContext=null;
  let after='',trail=[],textView=null,textTrail=[];
  const context=()=>JSON.stringify([window.raijinLocale?.()||'pt-BR',selection,taskId,after,textView,visit]);
  const textIdentity=value=>typeof value==='string'&&/^\/api\/observability\/text\/(tasks|events)\/[1-9][0-9]*$/.test(value);
  const rowText=row=>taskIndicators.has(selection)&&identity(row.task_id)?`/api/observability/text/tasks/${row.task_id}`:
    selection==='failures_24h'&&identity(row.event_id)?`/api/observability/text/events/${row.event_id}`:null;
  const date=value=>value?new Date(value).toLocaleString(raijinLocale()):'—';
  const button=(label,action)=>{
    const node=document.createElement('button');node.type='button';node.className='secondary';
    node.textContent=label;node.addEventListener('click',action);return node;
  };
  function shell(){
    if(target.dataset.evidenceContext===context()&&target.querySelector('#observability-details-body'))return;
    if(!target.querySelector('#observability-details-body')){
      const header=document.createElement('div');header.className='observability-details-header';
      const title=document.createElement('h3');title.id='observability-details-title';
      const controls=document.createElement('div');controls.className='row';controls.dataset.evidenceControls='';
      header.append(title,controls);
      const body=document.createElement('div');body.id='observability-details-body';
      body.textContent='Carregando evidências…';
      target.replaceChildren(header,body);
    }
    target.querySelector('h3').textContent=textView?'Texto da evidência':taskId?`Tarefa #${taskId}`:observabilityTitles[selection];
    const controls=target.querySelector('[data-evidence-controls]');controls.replaceChildren();
    if(textView)controls.append(button('Voltar',()=>{textView=null;textTrail=[];void load()}));
    else if(taskId)controls.append(button('Voltar',()=>{taskId=null;void load()}));
    else if(after)controls.append(button('Primeira página',()=>{after='';trail=[];void load()}));
    const refresh=button('Atualizar',()=>void load());refresh.id='observability-details-refresh';controls.append(refresh);
    controls.append(button('Fechar',close));
    target.dataset.evidenceContext=context();
  }
  function table(data){
    const rows=data.rows,body=document.querySelector('#observability-details-body');
    body.innerHTML=rows.length?`<div class="table-wrap"><table><thead><tr><th>Momento</th><th>Source</th><th>Wave</th><th>Tipo</th><th>Situação atual</th><th>Evidência</th></tr></thead><tbody>${rows.map(row=>`<tr><td>${escape(date(row.occurred_at))}</td><td>${escape(row.source||'—')}</td><td>${escape(row.wave||'—')}</td><td>${escape(row.type||'—')}</td><td>${escape(row.status||row.state||'—')}${row.recovered_at?`<br><small>em ${escape(date(row.recovered_at))}</small>`:''}</td><td>${escape(row.message||'—')}${row.size_bytes!=null?`<br><small>${bytes(row.progress_bytes||0)} / ${bytes(row.size_bytes)}</small>`:''}${row.free_bytes!=null?`<br><small>${bytes(row.free_bytes)} livres de ${bytes(row.total_bytes)}</small>`:''}</td></tr>`).join('')}</tbody></table></div>`:'<p class="hint">Nenhuma evidência atual para este indicador.</p>';
    // Link identities/order come from the same response, not a second GET.
    if(taskIndicators.has(selection))rows.forEach((row,index)=>{
      if(!identity(row.task_id))return;
      const cell=body.querySelector('tbody').rows[index].cells[5];
      const repeated=selection==='repeated_failures';
      const link=button(`Abrir tarefa #${row.task_id} · ${fmt(repeated?row.failure_count||0:row.attempts||0)} ${repeated?'falha(s)':'tentativa(s)'}`,
        ()=>void task(row.task_id,selection));
      link.dataset.taskId=String(row.task_id);cell.append(document.createElement('br'),link);
    });
    rows.forEach((row,index)=>{
      if(!row.message_truncated||!textIdentity(row.text_url))return;
      body.querySelector('tbody').rows[index].cells[5].append(document.createElement('br'),
        button('Ler texto completo',()=>void readText(row.text_url)));
    });
    if(Object.hasOwn(data,'next_cursor')){
      const controls=document.createElement('div');controls.className='row';controls.dataset.evidencePages='';
      controls.style.justifyContent='center';
      const previous=button('Anterior',()=>{after=trail.pop()||'';void load()});previous.disabled=!trail.length;
      const label=document.createElement('span');label.textContent=`Página ${trail.length+1}`;
      const next=button('Próxima',()=>{trail.push(after);after=data.next_cursor;void load()});next.disabled=!data.next_cursor;
      controls.append(previous,label,next);body.append(controls);
    }else if(data.truncated){
      const note=document.createElement('p');note.className='warning';
      note.textContent=`Exibindo as ${rows.length} evidências mais recentes.`;body.append(note);
    }
    if(data.read_model){
      const info=document.createElement('span');
      RaijinFreshness.update(info,data.read_model);
      body.prepend(info);
    }
  }
  function taskBody(value){
    const body=document.querySelector('#observability-details-body');
    const poll=value.kind==='POLL_RESTORE';
    const historical=poll?window.t('pollEvidence.history'):'Falhas registradas:';
    const next=poll?window.t('pollEvidence.next'):'Próxima tentativa:';
    body.innerHTML=`<p><b>Source:</b> ${escape(value.source_name)} · <b>Wave:</b> ${escape(value.wave_name)} #${value.wave_id}</p><p><b>Tipo:</b> ${escape(value.kind)} · <b>Estado:</b> ${escape(value.state)} · <b>Tentativas:</b> ${fmt(value.attempts)} · <b>${escape(historical)}</b> ${fmt(value.failure_count||0)}</p><p><b>Criada:</b> ${escape(date(value.created_at))} · <b>${escape(next)}</b> ${escape(date(value.available_at))} · <b>Lease:</b> ${escape(date(value.lease_expires_at))}</p><p><b>Worker:</b> ${escape(value.worker_id||'—')}</p><p class="${value.error?'warning':'hint'}"><b>Último erro:</b> ${escape(value.error||'Nenhum erro persistido.')}</p>`;
    if(poll&&value.failure_count){
      const note=document.createElement('p');note.className='hint';
      note.textContent=window.t('pollEvidence.explanation');body.append(note);
    }
    body.append(button('Abrir relatório da wave',()=>report(value.wave_id)));
    if(value.error_truncated&&textIdentity(value.text_url))body.append(button('Ler erro completo',()=>void readText(value.text_url)));
  }
  function textBody(value){
    const body=document.querySelector('#observability-details-body');body.replaceChildren();
    const note=document.createElement('p');note.className='hint';
    note.textContent=`Texto operacional atual, consultado em ${date(value.observed_at)}. Pode mudar entre trechos; esta visualização não é um snapshot de exportação.`;
    const content=document.createElement('pre');content.style.whiteSpace='pre-wrap';content.style.overflowWrap='anywhere';
    content.textContent=value.text??'Nenhum texto persistido.';
    const controls=document.createElement('div');controls.className='row';
    const previous=button('Trecho anterior',()=>{textView={...textView,offset:textTrail.pop()};void load()});previous.disabled=!textTrail.length;
    const next=button('Próximo trecho',()=>{textTrail.push(textView.offset);textView={...textView,offset:value.next_offset};void load()});
    next.disabled=value.next_offset===null;
    controls.append(previous,next);body.append(note,content,controls);
    if(value.offset_limit_reached){const warning=document.createElement('p');warning.className='warning';
      warning.textContent='Limite de navegação alcançado. Use a exportação CSV para consultar o texto integral.';body.append(warning)}
  }
  function readText(url){
    if(!textIdentity(url))return Promise.resolve(false);
    const parts=url.split('/'),id=Number(parts.at(-1));if(!identity(id))return Promise.resolve(false);
    textView={kind:parts.at(-2),id,offset:0};textTrail=[];return load();
  }
  const reader=RaijinPanelReads.create({
    path:()=>textView?`/api/observability/text/${textView.kind}/${textView.id}?offset=${textView.offset}`:
      taskId?`/api/task-details/${taskId}`:`/api/observability/details/${encodeURIComponent(selection)}${after?`?after=${encodeURIComponent(after)}`:''}`,
    target:'#observability-details-body',contextKey:context,visible:()=>open&&!target.classList.contains('hidden'),
    asyncPreparation:true,managedRead:true,priority:2,
    // Legacy generated_at is the request clock, not rendered evidence. It
    // must not rebuild an unchanged table on every explicit refresh.
    fingerprint:data=>{const {generated_at,...evidence}=data;return evidence},
    prepare:data=>{
      if(textView){
        if(!data||data.entity_type!==textView.kind||data.entity_id!==textView.id||data.offset!==textView.offset
            ||data.text!==null&&(typeof data.text!=='string'||[...data.text].length>8192)
            ||typeof data.more!=='boolean'||data.next_offset!==null&&(!count(data.next_offset)
              ||data.next_offset!==data.offset+8192||data.next_offset>2147483646||!data.more)
            ||data.more&&data.next_offset===null&&!data.offset_limit_reached
            ||data.consistency!=='CURRENT_CHUNK_ONLY'||data.reference!=='CURRENT_OPERATIONAL_TEXT')
          throw Error('Trecho de evidência incompatível.');
      }else if(taskId){
        if(!data||data.id!==taskId||!identity(data.wave_id)||!count(data.attempts)||!count(data.failure_count)
            ||['source_name','wave_name','kind','state'].some(key=>typeof data[key]!=='string')
            ||data.error!==null&&typeof data.error!=='string'
            ||data.error_truncated&&(!textIdentity(data.text_url)||data.text_url!==`/api/observability/text/tasks/${taskId}`))throw Error('Resposta de tarefa incompatível.');
      }else if(!data||data.indicator!==selection||!Array.isArray(data.rows)||data.rows.length>500
          ||typeof data.truncated!=='boolean'
          ||data.rows.some(row=>!row||typeof row!=='object'||Array.isArray(row)
            ||row.message_truncated&&(!textIdentity(row.text_url)||row.text_url!==rowText(row))
            ||taskIndicators.has(selection)&&row.task_id!=null&&(!identity(row.task_id)||!count(row.attempts)||!count(row.failure_count))))
        throw Error('Resposta de evidências incompatível.');
      if(!taskId&&!textView&&Object.hasOwn(data,'next_cursor')&&(data.next_cursor!==null&&(
          typeof data.next_cursor!=='string'||!data.next_cursor.length||data.next_cursor.length>2048)
          ||data.has_more!==(data.next_cursor!==null)||data.truncated!==data.has_more))throw Error('Página de evidências incompatível.');
      return data;
    },
    render:data=>{textView?textBody(data):taskId?taskBody(data):table(data);renderedContext=context()},
    onError:()=>{
      if(renderedContext!==context())document.querySelector('#observability-details-body').textContent=
        'Evidências indisponíveis no momento. Use Atualizar para tentar novamente.';
    },
  });
  function load(){
    shell();reader.scopeChanged();target.classList.remove('hidden');target.setAttribute('aria-busy','true');
    target.querySelector('#observability-details-refresh').disabled=true;
    const key=context();
    return reader.load().then(result=>{
      if(result&&open&&context()===key)target.scrollIntoView({block:'nearest',behavior:'smooth'});
      return result;
    }).finally(()=>{if(context()===key){
      target.setAttribute('aria-busy','false');target.querySelector('#observability-details-refresh').disabled=false;
    }});
  }
  function begin(){
    if(!open){++visit;returnFocus=document.activeElement;open=true;}
  }
  function show(indicator){
    if(!Object.hasOwn(observabilityTitles,indicator))return Promise.resolve(false);
    begin();if(selection!==indicator){after='';trail=[]}selection=indicator;taskId=null;textView=null;textTrail=[];return load();
  }
  function task(id,indicator=selection){
    if(!identity(id)||!Object.hasOwn(observabilityTitles,indicator))return Promise.resolve(false);
    begin();if(selection!==indicator){after='';trail=[]}selection=indicator;taskId=id;textView=null;textTrail=[];return load();
  }
  function close(){
    open=false;++visit;reader.reset();selection=null;taskId=null;after='';trail=[];textView=null;textTrail=[];
    target.classList.add('hidden');target.setAttribute('aria-busy','false');target.replaceChildren();
    delete target.dataset.evidenceContext;
    if(returnFocus?.isConnected)returnFocus.focus({preventScroll:true});returnFocus=null;
  }
  window.RaijinObservabilityDetails=Object.freeze({open:show,task,close});
})();
