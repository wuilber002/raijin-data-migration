/* Queue is global. A slow wave report never holds back the live status. */
(() => {
  const modal = '#wave-restore-modal';
  let wave = null;
  const unavailable = selector => () => {
    const node = $(selector);
    if (!node.children.length) node.textContent = 'Dados indisponíveis.';
  };
  function polling(selector, data) {
    const observed = data && (data.head_requests>0 || data.last_checked_objects>0 || data.throttle_retries>0);
    $(selector).innerHTML = observed ? restorePollingMarkup(data) : '';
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
  let selected = null;
  function identity(current) {
    const row = {...selected,...current};
    $('#queued-restore-identity').innerHTML = [
      ['Projeto',row.project_name || 'Não informado'],
      ['Source',row.source_name || 'Não informada'],
      ['Wave','(' + wave + ') ' + (row.wave_name || 'Não informada')],
    ].map(([label,name])=>`<b>${label}:</b> ${escape(name)}`).join('<br>');
  }
  const metric = (label,text) => text && text !== '—'
    ? `<div class="metric"><span>${label}</span><b>${escape(String(text))}</b></div>` : '';
  const field = (label,text) => text && text !== '—'
    ? `<div><b>${label}:</b> ${escape(String(text))}</div>` : '';
  const pair = (done,total,format) => Number.isFinite(done) && total > 0
    ? format(done) + ' / ' + format(total) : '';
  const failed = state => ['FAILED','RESTORE_REQUEST_FAILED','TRANSFERRED_WITH_ERRORS','VERIFICATION_FAILED'].includes(state);
  function renderLive(current) {
    identity(current);
    const row = {...selected,...current};
    const restore = current?.restore || {};
    const restoreTask = ['SUBMIT_BATCH_RESTORE','POLL_RESTORE'].includes(current?.task_kind);
    const metrics = [
      metric('Estado da wave',row.status),
      metric('Arquivos transferidos',pair(row.transferred_files,row.total_files,fmt)),
      metric('Dados transferidos',pair(row.transferred_bytes,row.total_bytes,bytes)),
      metric('Arquivos com falha',row.failed_files > 0 ? fmt(row.failed_files) : ''),
      metric('Estado da tarefa',current?.task_state),
      metric('Tempo aguardando',restoreTask && current.task_state==='READY' && restore.waiting_seconds>0
        ? duration(restore.waiting_seconds) : ''),
    ].join('');
    const details = [
      field('Batch job',restore.batch_job_id),
      field('Status AWS',restore.batch_status),
      field('Último polling',when(restore.last_poll_at)),
      field('Quantidade de polls',restore.poll_count>0 ? fmt(restore.poll_count) : ''),
      field('Próxima tentativa',restoreTask && current.task_state==='READY' ? when(restore.next_attempt_at) : ''),
    ].join('');
    $('#queued-restore-live').innerHTML = `
      ${!current && !selected ? '<p class="hint">Wave fora da fila ativa.</p>' : ''}
      ${metrics ? '<div class="grid">'+metrics+'</div>' : ''}
      ${details}
      ${restore.requested_objects>0 && Number.isFinite(restore.available_objects) ? restoreAvailabilityMarkup(restore) : ''}
      <div id="restore-live-polling"></div>
      ${restore.last_error && (failed(row.status)||failed(current?.task_state)) ? '<p class="error"><b>Falha atual:</b> ' + escape(restore.last_error) + '</p>' : ''}`;
    polling('#restore-live-polling',restore.availability_polling);
  }
  const live = RaijinPanelReads.create({
    ...options, path: '/api/transfer-queue', target: '#queued-restore-live',
    onError: unavailable('#queued-restore-live'),
    prepare: queue => {
      if (!Array.isArray(queue?.waves) || queue.project_id != null)
        throw Error('Resposta incompatível com a fila global.');
      return queue.waves.find(item => item.wave_id === wave) || null;
    },
    render: renderLive,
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
      const facts = [
        field('Estado do polling',data.polling?.state),
        field('Restore solicitado',when(t.requested_at)),
        field('Primeiro objeto disponível',when(t.first_available_at)),
        field('Todos os objetos disponíveis',when(t.last_available_at)),
        field('Tempo de restore',t.requested_at ? value(t.restore_elapsed_seconds,duration) : ''),
        field('Expiração temporária mais próxima',when(t.earliest_expiry_at)),
      ].join('');
      const requirement = data.restore_requirement;
      const note = requirement?.required===false && data.objects>0 ? 'Restore AWS não necessário para esta wave.'
        : requirement?.required===true && Number.isFinite(requirement.archive_objects) ? 'Restore AWS necessário para '+fmt(requirement.archive_objects)+' objeto(s).'
        : !facts && !attempts ? 'Sem evidência de restore no relatório.' : '';
      $('#queued-restore-report').innerHTML = `
        ${note ? '<p class="hint">'+escape(note)+'</p>' : ''}
        ${facts ? '<h3>Janela e acompanhamento</h3>'+facts : ''}
        <div id="restore-report-polling"></div>
        ${data.polling?.error && failed(data.polling.state) ? '<p class="error"><b>Erro do polling:</b> '+escape(data.polling.error)+'</p>' : ''}
        ${attempts ? '<details><summary>Histórico de tentativas de restore ('+data.restore_attempts.length+')</summary><ul>'+attempts+'</ul></details>' : ''}`;
      polling('#restore-report-polling',data.polling);
    },
  });
  function reset() {
    wave = null;
    selected = null;
    for (const reader of [live,report]) { reader.reset(); reader.scopeChanged(); }
  }
  function open(id) {
    if (!Number.isSafeInteger(id) || id <= 0) return;
    if (id !== wave) {
      reset();
      wave = id;
      selected = window.raijinMonitorWave?.(id);
      identity(null);
      $('#wave-restore-title').textContent = 'Acompanhamento do restore — wave #' + id;
      if(selected) renderLive(null);
      else $('#queued-restore-live').textContent = 'Consultando a fila…';
      $('#queued-restore-report').textContent = 'Preparando relatório…';
      $('#wave-restore-content').scrollTop = 0;
    }
    if (!visible()) openModal(modal);
    return Promise.allSettled([live.load(),report.load()]);
  }
  window.raijinQueuedRestore = {open,reset};
})();
