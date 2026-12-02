/* A new operations snapshot updates its cards, not the legacy health/queue
   loader chain. The host status is already a read-only timer publication. */
(() => {
  const reader = RaijinPanelReads.create({
    path: '/api/operations', target: '#health',
    visible: () => Boolean(document.querySelector('#view-dashboard.active, #view-queue.active')),
    prepare: async (operations, {signal}) => ({operations, platform: await api('/api/platform/status', {signal})}),
    fingerprint: ({operations, platform}) => {
      const {age_seconds, ...publishedHost} = platform;
      return {operations, platform: publishedHost};
    },
    render: ({operations, platform}) => {
      renderConsolePresence(operations.console_presence);
      renderPlatformHealthMetrics(operations);
      renderActivity(operations.activity, platform.resources || {});
      renderCompactWorkerStatus(operations, platform);
      window.OperationalShell?.enhanceCards({root: document.querySelector('#view-dashboard')});
    },
  });
  window.raijinRefreshOperationsPanel = options => reader.load(options);
  document.addEventListener('raijin:project-changed', () => {
    for (const selector of ['#activity', '#workers-status']) {
      const node = document.querySelector(selector);
      if (node) node.textContent = window.raijinLocale?.() === 'en-US' ? 'Preparing information…' : 'Preparando informações…';
    }
  });
})();
