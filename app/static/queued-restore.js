/* Queue is global. A slow wave report never holds back the live status. */
(() => {
  const modal = '#wave-restore-modal';
  let wave = null, liveData, reportData;
  const copy = (key, values) => window.t("queuedRestore." + key, values);
  const label = key => escape(copy(key));
  const unavailable = selector => () => {
    const node = $(selector);
    if (!node.children.length) notice(selector,'unavailable');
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
  const sourceButton = $('#restore-open-source');
  const canNavigate = () => ['ADMIN','OPERATOR'].includes(window.raijinConsoleRole);
  let destination = null, opening = false, generation = 0;
  sourceButton.addEventListener('click', async () => {
    if (!visible() || !destination || opening || !canNavigate()) return;
    const token = generation, id = destination;
    const current = () => token === generation && visible() && id === destination && canNavigate();
    opening = true;
    sourceButton.disabled = true;
    sourceButton.textContent = copy('opening');
    try {
      // Queue is global. Resolve ownership by ID, never by display name.
      const findSource = () => sources.find(source => String(source.id) === id);
      if (!findSource() || sourceListState !== 'ready') {
        await loadSources({waitForSource:false});
        if (!current()) return;
      }
      const source = findSource();
      if (!source) throw Error(copy('sourceUnavailable'));
      const project = String(source.migration_project_id || '');
      const selector = $('#migration-project-select');
      const hasProject = () => [...selector.options].some(option => option.value === project);
      if (project && !hasProject()) {
        await window.raijinRefreshProjectCatalog();
        if (!current()) return;
        if (!hasProject()) throw Error(copy('projectUnavailable'));
      }
      if (String(findSource()?.migration_project_id || '') !== project || !findSource())
        throw Error(copy('sourceChanged'));
      closeWaveRestoreModal();
      showView('migrations',{load:false,scroll:false});
      if (String(selectedSource) !== id) {
        $('#source-summary').textContent = copy('loadingSource');
        $('#source-context-tags').replaceChildren();
      }
      // Set both identifiers before notifying listeners to avoid loading the
      // previously selected source while the project selector is rebuilt.
      selectedSource = id;
      selector.value = project;
      if (window.raijinSelectedProjectId !== project) {
        selector.dispatchEvent(new Event('change',{bubbles:true}));
      } else {
        void applyProjectSourceContext();
        window.raijinResumeProjectPanels?.();
      }
      void selectSource().catch(error => {
        if (selectedSource === id && error.name !== 'AbortError') say(error.message,true);
      });
      $('#source-select-trigger').focus({preventScroll:true});
      $('.source-inventory-heading').scrollIntoView({block:'start'});
    } catch (error) {
      if (current()) say(error.message,true);
    } finally {
      if (token === generation) {
        opening = false;
        sourceButton.disabled = !destination;
        sourceButton.textContent = copy('goToSource');
      }
    }
  });
  function identity(current) {
    const row = {...selected,...current};
    destination = Number.isSafeInteger(row.source_id) && row.source_id > 0 ? String(row.source_id) : null;
    sourceButton.hidden = !canNavigate();
    sourceButton.disabled = opening || !destination;
    $('#queued-restore-identity').innerHTML = [
      ['project',row.project_name || copy('unknown')],
      ['source',row.source_name || copy('unknown')],
      ['wave','(' + wave + ') ' + (row.wave_name || copy('unknown'))],
    ].map(([key,name])=>`<b>${label(key)}:</b> ${escape(name)}`).join('<br>');
  }
  const metric = (key,text) => text && text !== '—'
    ? `<div class="metric"><span>${label(key)}</span><b>${escape(String(text))}</b></div>` : '';
  const field = (key,text) => text && text !== '—'
    ? `<div><b>${label(key)}:</b> ${escape(String(text))}</div>` : '';
  const pair = (done,total,format) => Number.isFinite(done) && total > 0
    ? format(done) + ' / ' + format(total) : '';
  const failed = state => ['FAILED','RESTORE_REQUEST_FAILED','TRANSFERRED_WITH_ERRORS','VERIFICATION_FAILED'].includes(state);
  function renderLive(current) {
    markPriority(current);
    identity(current);
    const row = {...selected,...current};
    const restore = current?.restore || {};
    const restoreTask = ['SUBMIT_BATCH_RESTORE','POLL_RESTORE'].includes(current?.task_kind);
    const metrics = [
      metric('waveState',row.status),
      metric('transferredFiles',pair(row.transferred_files,row.total_files,fmt)),
      metric('transferredData',pair(row.transferred_bytes,row.total_bytes,bytes)),
      metric('failedFiles',row.failed_files > 0 ? fmt(row.failed_files) : ''),
      metric('taskState',current?.task_state),
      metric('waitingTime',restoreTask && current.task_state==='READY' && restore.waiting_seconds>0
        ? duration(restore.waiting_seconds) : ''),
    ].join('');
    const pending = selected?.expiry_window;
    const first = selected?.expiry_clock?.expires_at;
    const untimed = pending?.pending_files > 0 && pending.untimed_files === pending.pending_files;
    const details = [
      field('pendingFiles',pending?.pending_files > 0
        ? fmt(pending.pending_files) + ' · ' + bytes(pending.pending_bytes) : ''),
      field('pendingExpiry',first ? when(first) : pending?.pending_files > 0
        ? window.t(untimed ? 'restoreMonitor.expiryUntimed' : 'restoreMonitor.expiryUnknown') : ''),
      field('lastPendingExpiry',pending?.last_expires_at !== first ? when(pending?.last_expires_at) : ''),
      field('batchJob',restore.batch_job_id),
      field('awsStatus',restore.batch_status),
      field('lastPoll',when(restore.last_poll_at)),
      field('pollCount',restore.poll_count>0 ? fmt(restore.poll_count) : ''),
      field('nextAttempt',restoreTask && current.task_state==='READY' ? when(restore.next_attempt_at) : ''),
    ].join('');
    const target = $('#queued-restore-live');
    delete target.dataset.restoreNotice;
    target.innerHTML = `
      ${!current && !selected ? '<p class="hint">' + label('outsideQueue') + '</p>' : ''}
      ${metrics ? '<div class="grid">'+metrics+'</div>' : ''}
      ${details}
      ${restore.requested_objects>0 && Number.isFinite(restore.available_objects) ? restoreAvailabilityMarkup(restore) : ''}
      <div id="restore-live-polling"></div>
      ${restore.last_error && (failed(row.status)||failed(current?.task_state)) ? '<p class="error"><b>' + label('currentFailure') + ':</b> ' + escape(restore.last_error) + '</p>' : ''}`;
    polling('#restore-live-polling',restore.availability_polling);
  }
  const live = RaijinPanelReads.create({
    ...options, path: '/api/transfer-queue', target: '#queued-restore-live',
    onError: unavailable('#queued-restore-live'),
    prepare: queue => {
      if (!Array.isArray(queue?.waves) || queue.project_id != null)
        throw Error(copy('queueMismatch'));
      return queue.waves.find(item => item.wave_id === wave) || null;
    },
    render: data => { liveData = data; renderLive(data); },
  });
  const report = RaijinPanelReads.create({
    ...options, path: () => '/api/waves/' + wave + '/report', target: '#queued-restore-report',
    onError: unavailable('#queued-restore-report'),
    prepare: data => {
      if (data?.wave_id !== wave || !Array.isArray(data.restore_attempts))
        throw Error(copy('reportMismatch'));
      return data;
    },
    render: data => { reportData = data; renderReport(data); },
  });
  function renderReport(data,{languageOnly=false}={}) {
    markPriority(data);
    const target = $('#queued-restore-report');
    const earlier = target.querySelector('details');
    const expanded = earlier?.open;
    const focused = earlier?.querySelector('summary') === document.activeElement;
    const retainedTiers = languageOnly ? target.querySelector(':scope > .wave-tiers') : null;
    const focusedTier = retainedTiers?.contains(document.activeElement) ? document.activeElement : null;
    const t = data.restore_timing || {};
    const attempts = data.restore_attempts.map(a => `<li><b>${escape(copy('attempt',{id:fmt(a.id)}))}</b>
      · ${label('awsSubmission')}: <b>${escape(a.submission || '—')}</b>
      ${a.job_id ? ' · ' + label('batchJob') + ': <code>' + escape(a.job_id) + '</code>' : ''}
      <br>${label('batchExecution')}: <b>${escape(a.status || '—')}</b>
      · ${escape(copy('attemptCounts',{accepted:value(a.succeeded,fmt),expected:value(a.expected,fmt),failed:value(a.failed,fmt)}))}
      ${a.failure_summary ? '<br><small class="error">' + escape(a.failure_summary) + '</small>' : ''}</li>`).join('');
    // A partial poll also has a last_available_at. It is not completion.
    const requirement = data.restore_requirement;
    const completed = t.requested_objects > 0 && t.available_objects === t.requested_objects
      && !(requirement?.archive_objects > t.requested_objects) && when(t.last_available_at) !== '—';
    const hasExpiry = t.earliest_expiry_at || t.latest_expiry_at;
    const facts = [
      field('pollState',data.polling?.state),
      field('requested',when(t.requested_at)),
      field('firstAvailable',when(t.first_available_at)),
      field('lastAvailable',completed ? when(t.last_available_at) : t.requested_at ? copy('unconfirmed') : ''),
      field('restoreTime',completed && t.requested_at ? value(t.restore_elapsed_seconds,duration) : ''),
      field('earliestExpiry',when(t.earliest_expiry_at)),
      field('latestExpiry',t.latest_expiry_at !== t.earliest_expiry_at ? when(t.latest_expiry_at) : ''),
      hasExpiry ? '<p class="hint">'+label('expiryNote')+'</p>' : '',
    ].join('');
    const note = requirement?.required===false && data.objects>0 ? copy('restoreNotRequired')
      : requirement?.required===true && Number.isFinite(requirement.archive_objects) ? copy('restoreRequired',{count:fmt(requirement.archive_objects)})
      : !facts && !attempts ? copy('noEvidence') : '';
    delete target.dataset.restoreNotice;
    target.innerHTML = `
      ${note ? '<p class="hint">'+escape(note)+'</p>' : ''}
      ${facts ? '<h3>'+label('window')+'</h3>'+facts : ''}
      <div id="restore-report-polling"></div>
      ${data.polling?.error && failed(data.polling.state) ? '<p class="error"><b>'+label('pollError')+':</b> '+escape(data.polling.error)+'</p>' : ''}
      ${attempts ? '<details id="queued-restore-attempts"><summary>'+escape(copy('attemptHistory',{count:fmt(data.restore_attempts.length)}))+'</summary><ul>'+attempts+'</ul></details>' : ''}`;
    if (retainedTiers) target.prepend(retainedTiers);
    else window.raijinRestoreTierProgress(target,data);
    polling('#restore-report-polling',data.polling);
    const details = target.querySelector('details');
    if (details && expanded) details.open = true;
    if (focused) details?.querySelector('summary').focus({preventScroll:true});
    focusedTier?.focus({preventScroll:true});
  }
  function notice(selector,key) {
    const target = $(selector);
    target.dataset.restoreNotice = key;
    target.textContent = copy(key);
  }
  function markPriority(data) {
    const badges = window.RaijinPriorityBadge;
    badges?.prepend($('#wave-restore-title'), badges.wave(data) || badges.wave(selected)
      || badges.wave(liveData) || badges.wave(reportData));
  }
  function localize() {
    if (!visible()) return;
    $('#wave-restore-title').textContent = copy('title',{id:wave});
    markPriority(selected);
    $(modal).querySelector('.modal-close').textContent = copy('close');
    sourceButton.textContent = copy(opening ? 'opening' : 'goToSource');
    if (liveData !== undefined || selected) renderLive(liveData);
    else identity(null);
    if (reportData !== undefined) renderReport(reportData,{languageOnly:true});
    $(modal).querySelectorAll('[data-restore-notice]').forEach(node => {
      node.textContent = copy(node.dataset.restoreNotice);
    });
  }
  document.addEventListener('raijin:language-changed',localize);
  function reset() {
    generation++;
    opening = false;
    destination = null;
    sourceButton.disabled = true;
    sourceButton.textContent = copy('goToSource');
    wave = null;
    selected = null;
    liveData = reportData = undefined;
    for (const reader of [live,report]) { reader.reset(); reader.scopeChanged(); }
  }
  function open(id) {
    if (!Number.isSafeInteger(id) || id <= 0) return;
    if (id !== wave) {
      reset();
      wave = id;
      selected = window.raijinMonitorWave?.(id);
      notice('#queued-restore-live','loadingQueue');
      notice('#queued-restore-report','preparingReport');
      $('#wave-restore-content').scrollTop = 0;
    }
    if (!visible()) openModal(modal);
    localize();
    return Promise.allSettled([live.load(),report.load()]);
  }
  window.raijinQueuedRestore = {open,reset};
})();
