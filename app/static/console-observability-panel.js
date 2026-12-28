/* Global evidence remains global when the project selection changes. Only
   visible values belong in the fingerprint; as-of notices are owned by api(). */
(() => {
  let lastData = null;
  const present = data => {
    const root = document.querySelector('#observability');
    const focused = root.contains(document.activeElement) ? document.activeElement.getAttribute('onclick') : null;
    renderObservability(data); // Includes existing deadline/repeated-failure cards.
    if (focused) [...root.querySelectorAll('button[onclick]')]
      .find(button => button.getAttribute('onclick') === focused)?.focus({preventScroll: true});
    window.OperationalShell?.enhanceCards({root});
  };
  const reader = RaijinPanelReads.create({
    path: '/api/observability', target: '#observability', asyncPreparation: true, managedRead: true, globalRead: true,
    contextKey: () => 'global',
    visible: () => Boolean(document.querySelector('#view-dashboard.active, #view-queue.active')),
    fingerprint: data => ({
      locale: window.raijinLocale?.(),
      failed: data.tasks.failed, retrying: data.tasks.retrying, repeated: data.tasks.repeated_failures,
      multipart: data.transfers.active_multipart_checkpoints, stalled: data.transfers.stalled,
      failures: data.events.failures_last_24h, deadlines: data.planning.restore_submission_deadline_missed,
      risk: data.restore_expiry.at_risk,
      waves: data.restore_expiry.waves.map(wave => [wave.source_name, wave.wave_name, wave.severity]),
    }),
    render: data => {
      lastData = data;
      present(data);
      window.RaijinHealthPanels.acceptObservation(data);
    },
    after: () => window.RaijinHealthPanels.recovered('observability'),
    onError: () => window.RaijinHealthPanels.failed('observability'),
  });
  window.raijinRefreshObservabilityPanel = options => reader.load(options);
  document.addEventListener('raijin:language-changed', () => {
    if (lastData) present(lastData);
  });
})();
