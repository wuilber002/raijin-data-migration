/* Read-only operational notifications backed by durable Event rows. */
(() => {
  const root = document.querySelector('#notification-center');
  if (!root) return;
  const list = root.querySelector('#notification-center-list');
  const more = root.querySelector('#notification-center-more');
  const severity = root.querySelector('#notification-center-severity');
  const period = root.querySelector('#notification-center-period');
  let cursor = null;
  let displayedPages = 0;
  let requestNumber = 0;
  const pageSize = 20;
  const labels = {ERROR: 'Erro', WARNING: 'Aviso', RESOLUTION: 'Resolução', INFO: 'Informação'};

  function eventRow(item) {
    const level = String(item.severity || 'INFO');
    const source = item.source_name || (item.source_id ? `Source #${item.source_id}` : 'Plataforma');
    const sourceLink = item.source_id
      ? `<button type="button" class="secondary notification-center-source" data-source-id="${Number(item.source_id)}">${escape(source)}</button>`
      : escape(source);
    const wave = item.wave_id
      ? `<button type="button" class="secondary notification-center-wave" data-wave-id="${Number(item.wave_id)}">${escape(item.wave_name || `Wave #${item.wave_id}`)}</button>`
      : '';
    const when = item.created_at ? new Date(item.created_at).toLocaleString(raijinLocale()) : '—';
    return `<article class="notification-center-item notification-center-${level.toLowerCase()}"><div class="notification-center-heading"><span class="notification-center-level">${labels[level] || labels.INFO}</span><time>${escape(when)}</time><strong>${escape(item.kind)}</strong></div><p>${escape(item.message)}</p><div class="notification-center-context">${sourceLink}${wave}</div></article>`;
  }

  async function load({append = false} = {}) {
    if (append && !cursor) return;
    const request = ++requestNumber;
    const projectId = String(window.raijinSelectedProjectId || '');
    const selectedSeverity = severity.value;
    const selectedPeriod = period.value;
    const previousCursor = append ? cursor : null;
    if (!append) {
      cursor = null;
      displayedPages = 0;
      list.textContent = 'Carregando notificações…';
      more.classList.add('hidden');
    }
    const params = new URLSearchParams({limit: String(pageSize), severity: selectedSeverity, since_hours: selectedPeriod});
    if (projectId) params.set('project_id', projectId);
    if (previousCursor) {
      params.set('before_id', String(previousCursor.id));
      params.set('before_at', previousCursor.created_at);
    }
    try {
      const rows = await api(`/api/events?${params}`);
      if (request !== requestNumber || projectId !== String(window.raijinSelectedProjectId || '') ||
          selectedSeverity !== severity.value || selectedPeriod !== period.value) return;
      if (!append) list.innerHTML = '';
      if (rows.length) list.insertAdjacentHTML('beforeend', rows.map(eventRow).join(''));
      else if (!append) list.innerHTML = '<p class="hint">Nenhuma notificação encontrada para os filtros selecionados.</p>';
      const last = rows.at(-1);
      cursor = rows.length === pageSize && last ? {id: last.id, created_at: last.created_at} : null;
      displayedPages = append ? displayedPages + 1 : 1;
      more.classList.toggle('hidden', !cursor);
    } catch (error) {
      if (request !== requestNumber) return;
      if (!append) list.innerHTML = `<p class="warning">Não foi possível consultar as notificações: ${escape(error.message)}</p>`;
      else say(`Notificações: ${error.message}`, true);
    }
  }

  severity.addEventListener('change', () => load());
  period.addEventListener('change', () => load());
  root.querySelector('#notification-center-refresh').addEventListener('click', () => load());
  more.addEventListener('click', () => load({append: true}));
  list.addEventListener('click', event => {
    const sourceButton = event.target.closest?.('[data-source-id]');
    if (sourceButton) {
      const sourceId = Number(sourceButton.dataset.sourceId);
      showView('migrations', {load: false});
      refreshMigration().then(() => {
        const select = document.querySelector('#source-select');
        if (!select || ![...select.options].some(option => Number(option.value) === sourceId)) {
          say(`Source #${sourceId} não está disponível no projeto atual.`, true);
          return;
        }
        select.value = String(sourceId);
        return selectSource();
      }).catch(error => say(`Abrir source: ${error.message}`, true));
      return;
    }
    const button = event.target.closest?.('[data-wave-id]');
    if (!button) return;
    report(Number(button.dataset.waveId)).catch(error => say(`Relatório da wave: ${error.message}`, true));
  });
  document.addEventListener('raijin:project-changed', () => load());
  const previousLoadHealth = loadHealth;
  loadHealth = async function () {
    await previousLoadHealth();
    if (document.querySelector('#view-dashboard')?.classList.contains('active') && displayedPages <= 1) await load();
  };
  const previousShowView = showView;
  showView = function (view, options) {
    const result = previousShowView(view, options);
    if (document.querySelector('#view-dashboard')?.classList.contains('active')) load();
    return result;
  };
  if (document.querySelector('#view-dashboard')?.classList.contains('active')) load();
})();
