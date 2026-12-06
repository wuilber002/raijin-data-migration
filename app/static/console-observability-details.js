/* One response owns each evidence table and its task links. Explicit reads
   share the existing coordinator; closing/navigating invalidates old work. */
(() => {
  const target=document.querySelector('#observability-details');
  if(!target)return;
  const taskIndicators=new Set(['failed_tasks','retrying_tasks','repeated_failures']);
  const identity=value=>Number.isSafeInteger(value)&&value>0;
  const count=value=>Number.isSafeInteger(value)&&value>=0;
  let selection=null,taskId=null,visit=0,open=false,returnFocus=null,renderedContext=null;
  const context=()=>JSON.stringify([window.raijinLocale?.()||'pt-BR',selection,taskId,visit]);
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
    target.querySelector('h3').textContent=taskId?`Tarefa #${taskId}`:observabilityTitles[selection];
    const controls=target.querySelector('[data-evidence-controls]');controls.replaceChildren();
    if(taskId)controls.append(button('Voltar',()=>void show(selection)));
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
    if(data.truncated){
      const note=document.createElement('p');note.className='warning';
      note.textContent=`Exibindo as ${rows.length} evidências mais recentes.`;body.append(note);
    }
    if(data.read_model){
      const info=document.createElement('p');info.className=data.read_model.availability==='STALE'?'warning':'hint';
      info.textContent=`${data.read_model.availability==='STALE'?'Evidências desatualizadas':'Evidências consolidadas'} · ${date(data.read_model.computed_at)}`;
      body.prepend(info);
    }
  }
  function taskBody(value){
    const body=document.querySelector('#observability-details-body');
    body.innerHTML=`<p><b>Source:</b> ${escape(value.source_name)} · <b>Wave:</b> ${escape(value.wave_name)} #${value.wave_id}</p><p><b>Tipo:</b> ${escape(value.kind)} · <b>Estado:</b> ${escape(value.state)} · <b>Tentativas:</b> ${fmt(value.attempts)} · <b>Falhas registradas:</b> ${fmt(value.failure_count||0)}</p><p><b>Criada:</b> ${escape(date(value.created_at))} · <b>Próxima tentativa:</b> ${escape(date(value.available_at))} · <b>Lease:</b> ${escape(date(value.lease_expires_at))}</p><p><b>Worker:</b> ${escape(value.worker_id||'—')}</p><p class="${value.error?'warning':'hint'}"><b>Último erro:</b> ${escape(value.error||'Nenhum erro persistido.')}</p>`;
    body.append(button('Abrir relatório da wave',()=>report(value.wave_id)));
  }
  const reader=RaijinPanelReads.create({
    path:()=>taskId?`/api/task-details/${taskId}`:`/api/observability/details/${encodeURIComponent(selection)}`,
    target:'#observability-details-body',contextKey:context,visible:()=>open&&!target.classList.contains('hidden'),
    // Legacy generated_at is the request clock, not rendered evidence. It
    // must not rebuild an unchanged table on every explicit refresh.
    fingerprint:data=>{const {generated_at,...evidence}=data;return evidence},
    prepare:data=>{
      if(taskId){
        if(!data||data.id!==taskId||!identity(data.wave_id)||!count(data.attempts)||!count(data.failure_count)
            ||['source_name','wave_name','kind','state'].some(key=>typeof data[key]!=='string')
            ||data.error!==null&&typeof data.error!=='string')throw Error('Resposta de tarefa incompatível.');
      }else if(!data||data.indicator!==selection||!Array.isArray(data.rows)||data.rows.length>500
          ||typeof data.truncated!=='boolean'
          ||data.rows.some(row=>!row||typeof row!=='object'||Array.isArray(row)
            ||taskIndicators.has(selection)&&row.task_id!=null&&(!identity(row.task_id)||!count(row.attempts)||!count(row.failure_count))))
        throw Error('Resposta de evidências incompatível.');
      return data;
    },
    render:data=>{taskId?taskBody(data):table(data);renderedContext=context()},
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
    begin();selection=indicator;taskId=null;return load();
  }
  function task(id,indicator=selection){
    if(!identity(id)||!Object.hasOwn(observabilityTitles,indicator))return Promise.resolve(false);
    begin();selection=indicator;taskId=id;return load();
  }
  function close(){
    open=false;++visit;reader.reset();selection=null;taskId=null;
    target.classList.add('hidden');target.setAttribute('aria-busy','false');target.replaceChildren();
    delete target.dataset.evidenceContext;
    if(returnFocus?.isConnected)returnFocus.focus({preventScroll:true});returnFocus=null;
  }
  window.RaijinObservabilityDetails=Object.freeze({open:show,task,close});
})();
