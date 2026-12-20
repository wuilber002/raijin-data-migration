/* Queue is global. A slow wave report never holds back the live status. */
(() => {
  const modal = '#wave-restore-modal';
  let wave = null;
  const unavailable = selector => () => {
    const node = $(selector);
    if (!node.children.length) node.textContent = 'Dados indisponíveis.';
  };
  function polling(selector, data) {
    $(selector).innerHTML = restorePollingMarkup(data);
    // Prefer live counters; retain the report as fallback in either order.
    const fallback = $('#restore-report-polling');
    if (fallback) fallback.hidden = Boolean($('#restore-live-polling')?.firstElementChild);
  }
  const visible = () => wave !== null && !$(modal).classList.contains('hidden');
  const value = (n, format) => Number.isFinite(n) && n >= 0 ? format(n) : '—';
  const when = date => date && Number.isFinite(Date.parse(date))
    ? new Date(date).toLocaleString(raijinLocale()) : '—';
  const options = {
    contextKey: () => String(wave), visible, priority: 2,
    globalRead: true, asyncPreparation: true, managedRead: true,
  };
  const live = RaijinPanelReads.create({
    ...options, path: '/api/transfer-queue', target: '#queued-restore-live',
    onError: unavailable('#queued-restore-live'),
    prepare: queue => {
      if (!Array.isArray(queue?.waves) || queue.project_id != null)
        throw Error('Resposta incompatível com a fila global.');
      return queue.waves.find(item => item.wave_id === wave) || null;
    },
    render: current => {
      const restore = current?.restore || {};
      const availability = Number.isFinite(restore.available_objects) && restoreAvailabilityMarkup(restore);
      $('#queued-restore-live').innerHTML = `
        <p><b>${escape(current?.source_name || '—')}</b> / <b>${escape(current?.wave_name || 'wave #' + wave)}</b></p>
        <div class="grid">
          <div class="metric"><span>Batch job</span><b>${restore.batch_job_id ? '<code>' + escape(restore.batch_job_id) + '</code>' : '—'}</b></div>
          <div class="metric"><span>Status AWS</span><b>${escape(restore.batch_status || '—')}</b></div>
          <div class="metric"><span>Disponibilidade</span><b>${availability || 'Aguardando confirmação'}</b></div>
          <div class="metric"><span>Estado da tarefa</span><b>${escape(current?.task_state || '—')}</b></div>
          <div class="metric"><span>Tempo aguardando</span><b>${value(restore.waiting_seconds,duration)}</b></div>
        </div>
        <p><b>Último polling:</b> ${when(restore.last_poll_at)} · <b>Quantidade de polls:</b> ${value(restore.poll_count,fmt)}
        <br><b>Próxima tentativa:</b> ${when(restore.next_attempt_at)}</p>
        <div id="restore-live-polling"></div>
        ${restore.last_error ? '<p class="error"><b>Último retorno:</b> ' + escape(restore.last_error) + '</p>' : ''}`;
      polling('#restore-live-polling',restore.availability_polling);
    },
  });
  const report = RaijinPanelReads.create({
    ...options, path: () => '/api/waves/' + wave + '/report', target: '#queued-restore-report',
    onError: unavailable('#queued-restore-report'),
    prepare: data => {
      if (data?.wave_id !== wave || !Array.isArray(data.restore_attempts))
        throw Error('Relatório de restore incompatível.');
      return data;
    },
    render: data => {
      const t = data.restore_timing || {};
      const attempts = data.restore_attempts.map(a => `<li><b>Tentativa #${escape(a.id)}</b>
        · submissão AWS: <b>${escape(a.submission || '—')}</b>
        ${a.job_id ? ' · Batch job: <code>' + escape(a.job_id) + '</code>' : ''}
        <br>Execução Batch: <b>${escape(a.status || '—')}</b>
        · ${value(a.succeeded,fmt)}/${value(a.expected,fmt)} aceitos · ${value(a.failed,fmt)} falhos
        ${a.failure_summary ? '<br><small class="error">' + escape(a.failure_summary) + '</small>' : ''}</li>`).join('');
      $('#queued-restore-report').innerHTML = `<h3>Janela e acompanhamento</h3>
        <p><b>Estado do polling:</b> ${escape(data.polling?.state || '—')}
        <br><b>Restore solicitado:</b> ${when(t.requested_at)}
        <br><b>Primeiro objeto disponível:</b> ${when(t.first_available_at)}
        <br><b>Todos os objetos disponíveis:</b> ${when(t.last_available_at)}
        <br><b>Tempo de restore:</b> ${value(t.restore_elapsed_seconds,duration)}
        <br><b>Expiração temporária mais próxima:</b> ${when(t.earliest_expiry_at)}</p>
        <div id="restore-report-polling"></div>
        ${data.polling?.error ? '<p class="error"><b>Erro do polling:</b> ' + escape(data.polling.error) + '</p>' : ''}
        <h3>Tentativas de restore</h3><ul>${attempts || '<li>Nenhuma tentativa Batch registrada.</li>'}</ul>`;
      polling('#restore-report-polling',data.polling);
    },
  });
  function reset() {
    wave = null;
    for (const reader of [live,report]) { reader.reset(); reader.scopeChanged(); }
  }
  function open(id) {
    if (!Number.isSafeInteger(id) || id <= 0) return;
    if (id !== wave) {
      reset();
      wave = id;
      $('#wave-restore-title').textContent = 'Acompanhamento do restore — wave #' + id;
      $('#queued-restore-live').textContent = 'Consultando a fila…';
      $('#queued-restore-report').textContent = 'Preparando relatório…';
      $('#wave-restore-content').scrollTop = 0;
    }
    if (!visible()) openModal(modal);
    return Promise.allSettled([live.load(),report.load()]);
  }
  window.raijinQueuedRestore = {open,reset};
})();
