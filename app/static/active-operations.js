// A small, local-only snapshot complements the detailed queues without
// issuing cloud requests or redrawing the entire migration view.
(() => {
  const target = document.getElementById('active-operations');
  if (!target) return;
  let detailController = null;
  const updateClocks = () => {
    if (document.hidden || !document.getElementById('view-queue')?.classList.contains('active')) return;
    for (const node of target.querySelectorAll('[data-active-clock-start]')) {
      const start = Date.parse(node.dataset.activeClockStart);
      if (Number.isFinite(start)) node.textContent = duration(Math.max(0, Math.floor((Date.now() - start) / 1000)));
    }
  };
  setInterval(updateClocks, 1000);
  const render = data => {
    detailController?.abort(); detailController = null;
    const items = data.items || [];
    if (!items.length) {
      target.innerHTML = '<p class="hint">Nenhuma tarefa ou pesquisa em execução agora. As filas abaixo mostram trabalhos aguardando e históricos.</p>';
      return;
    }
    const progress = item => {
      const current = Number(item.progress_current || 0);
      const total = Number(item.progress_total || 0);
      if (!total) return item.kind === 'DISCOVERY' ? `${fmt(current)} objeto(s) examinados` : 'Veja a fila detalhada';
      return `${fmt(current)} / ${fmt(total)} objeto(s) · ${fmt(Math.min(100, current * 100 / total))}%`;
    };
    const link = item => item.kind === 'DISCOVERY'
      ? `<button type="button" class="secondary active-operation-link" data-active-discovery="${Number(item.id)}">Pesquisa #${Number(item.id)}</button>`
      : `<button type="button" class="secondary active-operation-link" data-active-task="${Number(item.id)}">Tarefa #${Number(item.id)}</button>`;
    const lastSignal = item => item.last_event_at
      ? `${escape(item.last_event_kind)}<br><small>${new Date(item.last_event_at).toLocaleString(raijinLocale())}</small>`
      : item.checkpoint_at ? `Checkpoint<br><small>${new Date(item.checkpoint_at).toLocaleString(raijinLocale())}</small>` : '—';
    target.innerHTML = `<div class="active-operations-wrap"><table><thead><tr><th>Etapa / responsável</th><th>Source / wave</th><th>Progresso</th><th>Tempo</th><th>Último evento</th><th>Próxima ação</th><th>Detalhes</th></tr></thead><tbody>${items.map(item => `<tr><td><b>${escape(item.stage)}</b><br><small>${escape(item.owner)}</small></td><td>${escape(item.source_name)}${item.wave_name ? `<br><b>${escape(item.wave_name)}</b> <small>#${Number(item.wave_id)}</small>` : ''}</td><td>${progress(item)}</td><td data-active-clock-start="${escape(item.started_at || '')}">${duration(item.elapsed_seconds)}</td><td>${lastSignal(item)}</td><td>${escape(item.next_action)}</td><td>${link(item)}</td></tr>`).join('')}</tbody></table></div><div id="active-operation-detail" class="hint" aria-live="polite"></div><p class="hint">${items.length} operação(ões) exibida(s), até ${Number(data.limit_per_kind || 20)} por tipo.</p>`;
    updateClocks();
  };
  const reader = RaijinPanelReads.create({path: '/api/active-operations', target: '#active-operations', render,
    asyncPreparation: true, managedRead: true, priority: 1,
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
      detail.textContent = `Carregando tarefa #${id}…`;
      const done = RaijinPanelReads.progress?.(detail, controller.signal) || (() => {});
      try {
        const view = document.getElementById('view-queue');
        const task = await RaijinPanelReads.fetchLong(`/api/task-details/${id}`, {
          signal: controller.signal, managedRead: true,
          visible: () => Boolean(view?.classList.contains('active')), visibilityTarget: view,
        });
        if (controller.signal.aborted || detailController !== controller || document.getElementById('active-operation-detail') !== detail) return;
        const when = value => value ? new Date(value).toLocaleString(raijinLocale()) : '—';
        detail.innerHTML = `<h3>Tarefa #${Number(task.id)} · ${escape(task.state)}</h3><p><b>Etapa:</b> ${escape(task.kind)} · <b>Source:</b> ${escape(task.source_name)} · <b>Wave:</b> ${escape(task.wave_name)} (#${Number(task.wave_id)})</p><p><b>Tentativas:</b> ${Number(task.attempts)} · <b>Worker:</b> ${escape(task.worker_id || '—')} · <b>Próxima tentativa:</b> ${when(task.available_at)} · <b>Lease até:</b> ${when(task.lease_expires_at)}</p>${task.error ? `<p class="warning"><b>Último erro:</b> ${escape(task.error)}</p>` : ''}`;
        if (task.error_truncated) {
          const complete = document.createElement('button');complete.type='button';complete.className='secondary';
          complete.textContent='Abrir evidência completa';
          complete.addEventListener('click',()=>void window.openTaskEvidence(id,'failed_tasks'));
          detail.append(complete);
        }
        detail.scrollIntoView({behavior: 'smooth', block: 'nearest'});
      } catch (error) {
        if (!controller.signal.aborted && detailController === controller && document.getElementById('active-operation-detail') === detail)
          detail.textContent = `Não foi possível abrir a tarefa #${id}: ${error.message}`;
      } finally { done(); if (detailController === controller) detailController = null; }
    }
  });
})();
