// A small, local-only snapshot complements the detailed queues without
// issuing cloud requests or redrawing the entire migration view.
(() => {
  const target = document.getElementById('active-operations');
  if (!target) return;
  const render = data => {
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
    target.innerHTML = `<div class="active-operations-wrap"><table><thead><tr><th>Etapa / responsável</th><th>Source / wave</th><th>Progresso</th><th>Tempo</th><th>Último evento</th><th>Próxima ação</th><th>Detalhes</th></tr></thead><tbody>${items.map(item => `<tr><td><b>${escape(item.stage)}</b><br><small>${escape(item.owner)}</small></td><td>${escape(item.source_name)}${item.wave_name ? `<br><b>${escape(item.wave_name)}</b> <small>#${Number(item.wave_id)}</small>` : ''}</td><td>${progress(item)}</td><td>${duration(item.elapsed_seconds)}</td><td>${lastSignal(item)}</td><td>${escape(item.next_action)}</td><td>${link(item)}</td></tr>`).join('')}</tbody></table></div><p class="hint">${items.length} operação(ões) exibida(s), até ${Number(data.limit_per_kind || 20)} por tipo.</p>`;
  };
  let refreshId = 0;
  async function refreshActiveOperations() {
    if (!document.getElementById('view-queue')?.classList.contains('active')) return;
    const id = ++refreshId;
    try {
      const data = await api('/api/active-operations');
      if (id === refreshId && document.getElementById('view-queue')?.classList.contains('active')) render(data);
    } catch (error) {
      if (id === refreshId) target.textContent = `Não foi possível carregar as operações em andamento: ${error.message}`;
    }
  }
  target.addEventListener('click', event => {
    const discovery = event.target.closest('[data-active-discovery]');
    if (discovery) {
      const id = Number(discovery.dataset.activeDiscovery);
      void loadDiscoveryQueue(id);
      document.getElementById('discovery-queue')?.scrollIntoView({behavior: 'smooth', block: 'start'});
      return;
    }
    if (event.target.closest('[data-active-task]')) {
      document.getElementById('daily-queue')?.scrollIntoView({behavior: 'smooth', block: 'start'});
    }
  });
  const previousLoadHealth = loadHealth;
  loadHealth = async function () {
    await previousLoadHealth();
    await refreshActiveOperations();
  };
})();
