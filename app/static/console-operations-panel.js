/* Domain cards do not await the independent host timer publication. */
(() => {
  const reader = RaijinPanelReads.create({
    path: '/api/operations', target: '#health',
    visible: () => Boolean(document.querySelector('#view-dashboard.active, #view-queue.active')),
    fingerprint: ({time, read_model, ...data}) => data,
    render: data => window.RaijinHealthPanels.acceptOperations(data),
    after: () => window.RaijinHealthPanels.recovered('operations'),
    onError: () => window.RaijinHealthPanels.failed('operations'),
  });
  window.raijinRefreshOperationsPanel = options => reader.load(options);
})();
