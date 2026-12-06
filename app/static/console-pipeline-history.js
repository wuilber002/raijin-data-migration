/* One paged response owns the history and actions, including opt-in published
   points. Cursor navigation never clears a confirmed page on read failure. */
(() => {
  const card = document.querySelector('#pipeline-history-card');
  const target = document.querySelector('#pipeline-history');
  if (!card || !target) return;
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''),
    String(selectedSource || ''), window.raijinLocale?.() || 'pt-BR']);
  let shownContext = null,cursor='',desiredPage=0,confirmedPage=0,tokens=[''],nextCursor=null,busy=false,epoch=0;
  const navigate=(value,number)=>{if(busy)return;cursor=value;desiredPage=number;++epoch;reader.reset();void load()};
  function navigation(){
    const previous=target.querySelector('[data-pipeline-previous]'),next=target.querySelector('[data-pipeline-next]');
    if(previous)previous.disabled=busy||confirmedPage===0;
    if(next)next.disabled=busy||nextCursor==null;
    card.setAttribute('aria-busy',String(busy));
  }
  const reader = RaijinPanelReads.create({
    path: () => `/api/sources/${encodeURIComponent(selectedSource)}/pipeline-history?limit=20${cursor?`&after=${encodeURIComponent(cursor)}`:''}`,
    target: '#pipeline-history', contextKey: context,
    prepare: response => {
      const data=Array.isArray(response)?{source_id:Number(selectedSource),items:response,next_cursor:null,has_more:false}:response;
      if(!data||data.source_id!==Number(selectedSource)||!Array.isArray(data.items)
          ||!Array.isArray(response)&& (data.items.length>20||data.page_size!==20||typeof data.has_more!=='boolean'
            ||data.has_more!==(typeof data.next_cursor==='string'&&Boolean(data.next_cursor))
            ||data.next_cursor!=null&&(typeof data.next_cursor!=='string'||data.next_cursor.length>512)))
        throw new Error('Página de histórico incompatível.');
      const runs=data.items;
      if (!Array.isArray(runs) || runs.some(run => !run || !Number.isSafeInteger(run.id) || run.id < 1)
          || new Set(runs.map(run => run.id)).size !== runs.length)
        throw new Error('Resposta de histórico incompatível.');
      return {...data,requestedCursor:cursor,requestedPage:desiredPage};
    },
    render: data => {
      const runs=data.items;
      confirmedPage=data.requestedPage;cursor=data.requestedCursor;nextCursor=data.next_cursor;
      tokens=tokens.slice(0,confirmedPage+1);tokens[confirmedPage]=cursor;if(nextCursor)tokens[confirmedPage+1]=nextCursor;
      shownContext = context();
      card.classList.toggle('hidden', !runs.length);
      card.dataset.sourceId = String(selectedSource);
      target.innerHTML = runs.length ? `<p class="hint">Registro persistente da criação e administração do pipeline dinâmico desta origem. Cada execução preserva suas waves, parâmetros e linha do tempo mesmo após a migração ser concluída.</p><table><thead><tr><th>Execução</th><th>Status</th><th>Waves</th><th>Planejamento</th><th>Restore</th><th>Estratégia</th><th>Criada</th><th>Concluída</th><th></th></tr></thead><tbody>${runs.map(run => `<tr data-pipeline-run-id="${run.id}"><td>#${run.id} <small>${escape(run.planner_version)}</small>${run.recovered_from_run_id ? `<br><small data-pipeline-recovered-from>Recuperação da execução #${escape(run.recovered_from_run_id)}</small>` : ''}${run.successor_run_id ? `<br><small data-pipeline-successor>Reassimilada na execução #${escape(run.successor_run_id)}</small>` : ''}</td><td>${pipelineHistoryStatus(run.status)}${run.restore_validation_wave_id ? `<br><small>Validação isolada da wave #${escape(run.restore_validation_wave_id)}; demais restores retidos.</small>` : ''}</td><td>${fmt(run.completed_waves)} / ${fmt(run.waves)}</td><td>${bytes(run.target_max_bytes)} · limite automático ${duration(run.target_transfer_seconds)}${run.max_objects ? ` · máx. ${fmt(run.max_objects)} objetos` : ''}</td><td>${escape(run.restore_tier)} / ${duration(Number(run.restore_days || 0) * 86400)}${run.scheduled_restores ? ' · antecipado' : ''}</td><td>${run.transfer_strategy === 'AS_OBJECTS_AVAILABLE' ? 'Assim que disponível' : 'Após todos restaurados'}</td><td>${flightBoardDate(run.created_at)}</td><td>${flightBoardDate(run.completed_at)}</td><td><button class="secondary" type="button" data-pipeline-flight-board>Ver bordo</button></td></tr>`).join('')}</tbody></table>` : '';
      const rows = target.querySelectorAll('tbody tr');
      runs.forEach((run, index) => {
        const cell = rows[index].lastElementChild;
        cell.querySelector('[data-pipeline-flight-board]').onclick = () => showPipelineHistoryFlightBoard(run.id);
        if (!run.restore_validation_wave_id
            && (run.planner_version !== 'v5-import-list' || ['COMPLETED', 'HISTORICAL'].includes(run.status))) return;
        const button = document.createElement('button');
        button.type = 'button'; button.className = 'secondary'; button.dataset.requiredRole = 'OPERATOR';
        if (run.restore_validation_wave_id) {
          button.textContent = 'Liberar próximas waves';
          button.disabled = !run.restore_validation_can_release;
          button.dataset.pipelineValidationRunId = String(run.id);
          button.dataset.help = run.restore_validation_can_release
            ? 'Após revisar o relatório da wave de validação, permitir novos restores AWS.'
            : 'Aguarde a evidência por objeto de que a AWS aceitou todos os pedidos de restore da wave.';
          button.onclick = () => releasePipelineRestoreValidation(run.id, run.restore_validation_wave_id);
        } else {
          button.textContent = 'Reassimilar pipeline';
          button.dataset.pipelineRecoveryRunId = String(run.id);
          button.onclick = () => recoverImportPipeline(run.id);
        }
        cell.prepend(button);
      });
      if(data.read_model){
        const info=document.createElement('p');info.className=data.read_model.availability==='STALE'?'warning':'hint';
        const stamp=new Date(data.read_model.computed_at);
        info.textContent=`${data.read_model.availability==='STALE'?'Histórico desatualizado':'Histórico consolidado'}${Number.isFinite(stamp.getTime())?` · ${stamp.toLocaleString('pt-BR')}`:''}`;
        target.prepend(info);
      }
      if(runs.length||confirmedPage){
        const nav=document.createElement('div');nav.className='pipeline-history-navigation';
        nav.style.cssText='display:flex;align-items:center;justify-content:center;gap:.6rem;margin-top:.8rem';
        nav.setAttribute('role','navigation');nav.setAttribute('aria-label','Páginas do histórico de pipelines');
        const previous=document.createElement('button'),next=document.createElement('button'),label=document.createElement('span');
        previous.type=next.type='button';previous.className=next.className='secondary';
        previous.textContent='<';next.textContent='>';previous.dataset.pipelinePrevious='';next.dataset.pipelineNext='';
        previous.setAttribute('aria-label','Pipelines anteriores');next.setAttribute('aria-label','Próximos pipelines');
        label.textContent=`Página ${confirmedPage+1}`;label.setAttribute('aria-live','polite');
        previous.onclick=()=>navigate(tokens[confirmedPage-1]||'',confirmedPage-1);
        next.onclick=()=>navigate(nextCursor,confirmedPage+1);
        nav.append(previous,label,next);target.append(nav);navigation();
      }
      // A deleted final page must retain its Previous control, not hide it.
      if(confirmedPage)card.classList.remove('hidden');
    },
  });
  function changed() {
    reader.scopeChanged();
    if (shownContext !== context()) {
      ++epoch;cursor='';desiredPage=confirmedPage=0;tokens=[''];nextCursor=null;busy=false;
      shownContext = null; card.classList.add('hidden');
      delete card.dataset.sourceId; target.textContent = '';
    }
  }
  for (const name of ['raijin:source-changed', 'raijin:project-changed'])
    document.addEventListener(name, changed);
  function load(options){
    changed();
    if (!selectedSource) { reader.reset(); card.classList.add('hidden'); return Promise.resolve(false); }
    // Show preparation/failure on the first read, but never blank a confirmed
    // table during refresh. Empty successful responses alone hide the card.
    if (shownContext !== context()) {
      card.classList.remove('hidden'); target.textContent = 'Carregando histórico do pipeline…';
    }
    busy=true;navigation();const generation=epoch;
    return reader.load(options).finally(()=>{if(generation===epoch){busy=false;navigation()}});
  }
  window.raijinRefreshPipelineHistory = load;
})();
