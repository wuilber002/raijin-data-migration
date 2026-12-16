/* Domain cards do not await the independent host timer publication. */
(() => {
  let freshness = null;
  const updateFreshness = data => {
    const model = data?.read_model;
    if (!model) { freshness?.remove(); freshness = null; return; }
    const target = document.querySelector('#health');
    if (!target) return;
    if (!freshness?.isConnected) {
      freshness = document.createElement('p');
      freshness.dataset.operationsFreshness = '';
      freshness.setAttribute('role', 'status');
      target.before(freshness);
    }
    const en = window.raijinLocale?.() === 'en-US';
    const state = model.availability;
    const stamp = new Date(model.computed_at ?? NaN);
    const date = Number.isFinite(stamp.getTime()) ? ` · ${stamp.toLocaleString(en ? 'en-US' : 'pt-BR')}` : '';
    freshness.className = state === 'AVAILABLE' ? 'hint' : 'warning';
    freshness.textContent = (state === 'AVAILABLE' ? (en ? 'Operations consolidated' : 'Operações consolidadas')
      : state === 'STALE' ? (en ? 'Operations data out of date' : 'Dados de operações desatualizados')
      : (en ? 'Operations data being prepared' : 'Dados de operações em preparação')) + date;
  };
  document.addEventListener('raijin:project-changed', () => { freshness?.remove(); freshness = null; });
  const reader = RaijinPanelReads.create({
    path: '/api/operations', target: '#health', asyncPreparation: true, priority: 0, managedRead: true,
    visible: () => Boolean(document.querySelector('#view-dashboard.active, #view-queue.active')),
    fingerprint: ({time, read_model, ...data}) => data,
    render: data => window.RaijinHealthPanels.acceptOperations(data),
    after: data => { updateFreshness(data); window.RaijinHealthPanels.recovered('operations'); },
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  window.raijinRefreshOperationsPanel = options => reader.load(options);
})();
