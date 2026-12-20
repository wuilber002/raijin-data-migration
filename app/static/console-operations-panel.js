/* Domain cards do not await the independent host timer publication. */
(() => {
  const freshness = {project: null, global: null};
  const updateFreshness = (data, scope = 'project') => {
    const model = data?.read_model;
    if (!model) { freshness[scope]?.remove(); freshness[scope] = null; return; }
    const target = document.querySelector(scope === 'global' ? '#activity' : '#health');
    if (!target) return;
    if (!freshness[scope]?.isConnected) {
      freshness[scope] = document.createElement('p');
      freshness[scope].dataset.operationsFreshness = scope;
      freshness[scope].setAttribute('role', 'status');
      target.before(freshness[scope]);
    }
    const en = window.raijinLocale?.() === 'en-US';
    const state = model.availability;
    const stamp = new Date(model.computed_at ?? NaN);
    const date = Number.isFinite(stamp.getTime()) ? ` · ${stamp.toLocaleString(en ? 'en-US' : 'pt-BR')}` : '';
    freshness[scope].className = state === 'AVAILABLE' ? 'hint' : 'warning';
    freshness[scope].textContent = (state === 'AVAILABLE' ? (en ? 'Operations consolidated' : 'Operações consolidadas')
      : state === 'STALE' ? (en ? 'Operations data out of date' : 'Dados de operações desatualizados')
      : (en ? 'Operations data being prepared' : 'Dados de operações em preparação')) + date;
  };
  document.addEventListener('raijin:project-changed', () => { freshness.project?.remove(); freshness.project = null; });
  const reader = RaijinPanelReads.create({
    path: '/api/operations', target: '#health', hintIntervalMs: 30000, asyncPreparation: true, priority: 0, managedRead: true,
    visible: () => Boolean(document.querySelector('#view-dashboard.active')),
    fingerprint: ({time, read_model, ...data}) => data,
    render: data => window.RaijinHealthPanels.acceptOperations(data),
    after: data => { updateFreshness(data); window.RaijinHealthPanels.recovered('operations'); },
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  const queueReader = RaijinPanelReads.create({
    path: '/api/operations', target: '#activity', hintIntervalMs: 30000, asyncPreparation: true, priority: 0, managedRead: true, globalRead: true,
    contextKey: () => window.raijinLocale?.() || 'pt-BR',
    visible: () => Boolean(document.querySelector('#view-queue.active')),
    fingerprint: ({time, read_model, ...data}) => data,
    render: data => window.RaijinHealthPanels.acceptOperations(data, 'global'),
    after: data => { updateFreshness(data, 'global'); window.RaijinHealthPanels.recovered('operations'); },
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  window.raijinRefreshOperationsPanel = options => document.querySelector('#view-queue.active') ? queueReader.load(options) : reader.load(options);
})();
