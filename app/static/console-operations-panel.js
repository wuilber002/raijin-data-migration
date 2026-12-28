/* Domain cards do not await the independent host timer publication. */
(() => {
  const freshness = {status: null, global: null};
  const updateFreshness = (data, scope = 'status') => {
    const model = data?.read_model;
    if (!model) { freshness[scope]?.remove(); freshness[scope] = null; return; }
    const target = document.querySelector(scope === 'global' ? '#activity' : '#health');
    if (!target) return;
    const node = freshness[scope] ??= document.createElement('span');
    node.dataset.operationsFreshness = scope;
    RaijinFreshness.update(node, model, 'operations');
    const heading = target.closest('section')?.querySelector('h2');
    if (heading && node.classList.contains('help')) {
      if (node.parentNode !== heading) heading.append(node);
    } else if (target.previousElementSibling !== node) target.before(node);
  };
  const reader = RaijinPanelReads.create({
    path: '/api/operations', target: '#health', hintIntervalMs: 30000, asyncPreparation: true, priority: 0, managedRead: true, globalRead: true,
    contextKey: () => 'global',
    visible: () => Boolean(document.querySelector('#view-dashboard.active')),
    fingerprint: ({time, read_model, ...data}) => [window.raijinLocale?.(), data],
    render: data => window.RaijinHealthPanels.acceptOperations(data, 'status'),
    after: data => { updateFreshness(data); window.RaijinHealthPanels.recovered('operations'); },
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  const queueReader = RaijinPanelReads.create({
    path: '/api/operations', target: '#activity', hintIntervalMs: 30000, asyncPreparation: true, priority: 0, managedRead: true, globalRead: true,
    contextKey: () => 'global',
    visible: () => Boolean(document.querySelector('#view-queue.active')),
    fingerprint: ({time, read_model, ...data}) => [window.raijinLocale?.(), data],
    render: data => window.RaijinHealthPanels.acceptOperations(data, 'global'),
    after: data => { updateFreshness(data, 'global'); window.RaijinHealthPanels.recovered('operations'); },
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  window.raijinRefreshOperationsPanel = options => document.querySelector('#view-queue.active') ? queueReader.load(options) : reader.load(options);
})();
