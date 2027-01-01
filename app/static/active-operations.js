// A small, local-only snapshot complements the detailed queues without
// issuing cloud requests or redrawing the entire migration view.
(() => {
  const target = document.getElementById('active-operations');
  if (!target) return;
  const copy = (key, fallback, values = {}) => {
    const id = 'activeOperations.' + key, value = window.t?.(id, values);
    return value && value !== id ? value : fallback.replace(/{{(\w+)}}/g, (_, name) => values[name] ?? '');
  };
  const serverCopy = value => window.uiText?.(value) ?? value;
  let lastData = null, taskView = null;
  let detailController = null;
  const context = () => 'global';
  document.addEventListener('raijin:language-changed', () => {
    if (lastData && target.isConnected) render(lastData, true);
  });
  const markDetailStale = detail => {
    detail.dataset.activeDetailStale = 'true';
    if (detail.dataset.activeDetailLoaded !== 'true' || detail.querySelector('[data-active-detail-stale-note]')) return;
    const note = document.createElement('p'); note.className = 'warning'; note.dataset.activeDetailStaleNote = '';
    note.textContent = copy('stale',"A lista foi atualizada; o detalhe preservado pode estar desatualizado. Selecione a tarefa novamente para atualizar.");
    detail.append(note);
  };
  const updateClocks = () => {
    if (document.hidden || !document.getElementById('view-queue')?.classList.contains('active')) return;
    for (const node of target.querySelectorAll('[data-active-clock-start]')) {
      const start = Date.parse(node.dataset.activeClockStart);
      if (Number.isFinite(start)) node.textContent = duration(Math.max(0, Math.floor((Date.now() - start) / 1000)));
    }
  };
  setInterval(updateClocks, 1000);
  const render = (data, languageOnly = false) => {
    lastData = data;
    const items = data.items;
    const previousDetail = target.querySelector('#active-operation-detail');
    const detailFocus = previousDetail?.contains(document.activeElement) ? document.activeElement : null;
    const selectedTask = Number(previousDetail?.dataset.activeDetailTask);
    const preserveDetail = Number.isSafeInteger(selectedTask) && selectedTask > 0 &&
      items.some(item => item.kind !== 'DISCOVERY' && Number(item.id) === selectedTask);
    if (!preserveDetail) { detailController?.abort(); detailController = null; taskView = null; }
    if (!items.length) {
      target.innerHTML = `<p class="hint">${copy('empty',"Nenhuma tarefa ou pesquisa em execução agora. As filas abaixo mostram trabalhos aguardando e históricos.")}</p>`;
      return;
    }
    const clock = (start, seconds) => seconds == null ? '—' :
      `<span data-active-clock-start="${escape(start || '')}">${duration(seconds)}</span>`;
    const times = item => !item.transfer_state ? clock(item.started_at, item.elapsed_seconds) :
      `${copy('queueTime','Fila')}: ${clock(item.queued_at,item.queue_seconds)}<br>` +
      `${copy('executionTime','Execução atual')}: ${clock(item.execution_started_at,item.execution_seconds)}`;
    const progress = item => {
      if (item.transfer_state === 'COPYING') return copy('copying','Transferindo');
      if (item.transfer_state === 'WAITING_SLOT') return copy('waitingSlot','Aguardando vaga no Raiju');
      if (item.transfer_state === 'REVALIDATING') return copy('revalidating','Aguardando revalidação');
      const current = Number(item.progress_current || 0);
      const total = Number(item.progress_total || 0);
      if (!total) return item.kind === 'DISCOVERY' ? copy('examined',"{{count}} objeto(s) examinados",{count:fmt(current)}) : copy('detailed',"Veja a fila detalhada");
      return copy('progress',"{{current}} / {{total}} objeto(s) · {{percent}}%",{current:fmt(current),total:fmt(total),percent:fmt(Math.min(100, current * 100 / total))});
    };
    const link = item => item.kind === 'DISCOVERY'
      ? `<button type="button" class="secondary active-operation-link" data-active-discovery="${Number(item.id)}">${copy('search',"Pesquisa #{{id}}",{id:fmt(item.id)})}</button>`
      : `<button type="button" class="secondary active-operation-link" data-active-task="${Number(item.id)}">${copy('task',"Tarefa #{{id}}",{id:fmt(item.id)})}</button>`;
    const lastSignal = item => item.last_event_at
      ? `${escape(item.last_event_kind)}<br><small>${new Date(item.last_event_at).toLocaleString(raijinLocale())}</small>`
      : item.checkpoint_at ? `Checkpoint<br><small>${new Date(item.checkpoint_at).toLocaleString(raijinLocale())}</small>` : '—';
    const polling = item => item.task_kind === 'POLL_RESTORE' || item.stage === 'Restore e disponibilidade';
    const stage = item => polling(item) ? copy('monitor', 'Consulta periódica de restore') : serverCopy(item.stage);
    const next = item => polling(item) ? copy('monitorNote', 'Consulta ao S3, sem iniciar cópia') : serverCopy(item.next_action);
    target.innerHTML = `<div class="active-operations-wrap"><table><thead><tr><th>${copy('stageOwner',"Etapa / responsável")}</th><th>${copy('sourceWave',"Source / wave")}</th><th>${copy('progressHeading',"Progresso")}</th><th>${copy('time',"Tempo")}</th><th>${copy('event',"Último evento")}</th><th>${copy('next',"Próxima ação")}</th><th>${copy('details',"Detalhes")}</th></tr></thead><tbody>${items.map(item => `<tr><td><b>${escape(stage(item))}</b><br><small>${escape(item.owner)}</small></td><td>${escape(item.source_name)}${item.wave_name ? `<br>${window.RaijinPriorityBadge?.wave(item)||""}<b>${escape(item.wave_name)}</b> <small>#${Number(item.wave_id)}</small>` : ''}</td><td>${progress(item)}</td><td>${times(item)}</td><td>${lastSignal(item)}</td><td>${escape(next(item))}</td><td>${link(item)}</td></tr>`).join('')}</tbody></table></div><div id="active-operation-detail" class="hint" aria-live="polite"></div><p class="hint">${copy('count',"{{count}} operação(ões) exibida(s), até {{limit}} por tipo.",{count:fmt(items.length),limit:fmt(Number(data.limit_per_kind || 20))})}</p>`;
    if (preserveDetail) {
      target.querySelector('#active-operation-detail').replaceWith(previousDetail);
      if (languageOnly) renderTaskView(previousDetail);
      else markDetailStale(previousDetail);
      if (detailFocus) (detailFocus.isConnected ? detailFocus : previousDetail.querySelector('button'))?.focus({preventScroll: true});
    }
    updateClocks();
  };
  function renderTaskView(detail) {
    if (!taskView) return;
    const {id, task, error} = taskView;
    if (!task) {
      if (error) detail.textContent = copy('failed',"Não foi possível abrir a tarefa #{{id}}: {{message}}",{id:fmt(id),message:error});
      else if (detail.firstChild?.nodeType === Node.TEXT_NODE)
        detail.firstChild.nodeValue = copy('loading',"Carregando tarefa #{{id}}…",{id:fmt(id)});
      return;
    }
    const when = value => value ? new Date(value).toLocaleString(raijinLocale()) : '—';
    const monitor = task.kind === 'POLL_RESTORE';
    const counter = monitor ? copy('checks', 'Ciclos de consulta') : copy('attempts',"Tentativas");
    const schedule = monitor ? copy('nextCheck', 'Próxima consulta') : copy('retry',"Próxima tentativa");
    detail.innerHTML = `<h3>${copy('task',"Tarefa #{{id}}",{id:fmt(task.id)})} · ${escape(task.state)}</h3><p><b>${copy('stage',"Etapa")}:</b> ${escape(monitor ? copy('monitor', 'Consulta periódica de restore') : task.kind)} · <b>Source:</b> ${escape(task.source_name)} · <b>Wave:</b> ${window.RaijinPriorityBadge?.wave(task)||""}${escape(task.wave_name)} (#${Number(task.wave_id)})</p><p><b>${counter}:</b> ${Number(task.attempts)} · <b>Worker:</b> ${escape(task.worker_id || '—')} · <b>${schedule}:</b> ${monitor && task.state !== 'READY' ? '—' : when(task.available_at)} · <b>${copy('lease',"Lease até")}:</b> ${when(task.lease_expires_at)}</p>${task.error ? `<p class="warning"><b>${copy('error',"Último erro")}:</b> ${escape(task.error)}</p>` : ''}`;
    detail.dataset.activeDetailLoaded = 'true';
    if (detail.dataset.activeDetailStale === 'true') markDetailStale(detail);
    if (task.error_truncated) {
      const complete = document.createElement('button');complete.type='button';complete.className='secondary';
      complete.textContent=copy('evidence',"Abrir evidência completa");
      complete.addEventListener('click',()=>void window.openTaskEvidence(id,'failed_tasks'));
      detail.append(complete);
    }
  }
  const reader = RaijinPanelReads.create({path: '/api/active-operations', target: '#active-operations', render,
    prepare: data => {
      const valid = data && typeof data === 'object' && !Array.isArray(data) && Array.isArray(data.items)
        && data.items.length <= 40 && data.items.every(item => item && typeof item === 'object' && !Array.isArray(item)
          && (item.kind === 'TASK' || item.kind === 'DISCOVERY') && Number.isSafeInteger(item.id) && item.id > 0);
      if (!valid) throw new TypeError(copy('invalid',"Resposta de operações em andamento incompleta."));
      return data;
    },
    asyncPreparation: true, managedRead: true, globalRead: true, contextKey: context, priority: 1,
    visible: () => document.getElementById('view-queue')?.classList.contains('active')});
  async function refreshActiveOperations(options) {
    if (!document.getElementById('view-queue')?.classList.contains('active')) return;
    return reader.load(options);
  }
  window.refreshActiveOperations = refreshActiveOperations;
  target.addEventListener('click', async event => {
    const discovery = event.target.closest('[data-active-discovery]');
    if (discovery) {
      const id = Number(discovery.dataset.activeDiscovery);
      void loadDiscoveryQueue(id);
      document.getElementById('discovery-queue')?.scrollIntoView({behavior: 'smooth', block: 'start'});
      return;
    }
    const taskButton = event.target.closest('[data-active-task]');
    if (taskButton) {
      const detail = document.getElementById('active-operation-detail');
      if (!detail) return;
      const id = Number(taskButton.dataset.activeTask);
      detailController?.abort(); const controller = new AbortController(); detailController = controller;
      detail.dataset.activeDetailTask = String(id); detail.dataset.activeDetailLoaded = 'false';
      delete detail.dataset.activeDetailStale;
      taskView = {id};
      detail.textContent = copy('loading',"Carregando tarefa #{{id}}…",{id:fmt(id)});
      const done = RaijinPanelReads.progress?.(detail, controller.signal) || (() => {});
      try {
        const view = document.getElementById('view-queue');
        const task = await RaijinPanelReads.fetchLong(`/api/task-details/${id}`, {
          signal: controller.signal, managedRead: true,
          visible: () => Boolean(view?.classList.contains('active')), visibilityTarget: view,
        });
        if (controller.signal.aborted || detailController !== controller || document.getElementById('active-operation-detail') !== detail) return;
        taskView = {id, task}; renderTaskView(detail);
        detail.scrollIntoView({behavior: 'smooth', block: 'nearest'});
      } catch (error) {
        if (!controller.signal.aborted && detailController === controller && document.getElementById('active-operation-detail') === detail) {
          taskView = {id, error:error.message}; renderTaskView(detail);
        }
      } finally { done(); if (detailController === controller) detailController = null; }
    }
  });
})();
