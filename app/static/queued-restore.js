/* Queue is global. A slow wave report never holds back the live status. */
(() => {
  const modal = '#wave-restore-modal';
  let wave = null, liveData, reportData, reportPainter, identityPainter, livePainter;
  const defaults = {
    "tier": "S3 tier",
    "tierProgress": "Files transferred within tier",
    "emptyTiers": "No files in this wave.",
    "missingTiers": "Transfer progress by tier is unavailable.",
    "title": "Restore monitoring — wave #{{id}}",
    "close": "Close",
    "goToSource": "Go to source",
    "opening": "Opening…",
    "sourceHelp": "Open this wave's source on the Migrations page.",
    "openingHelp": "Locating the source and its project before opening Migrations.",
    "waitingSource": "Waiting for the wave's source.",
    "sourceUnavailable": "Source unavailable.",
    "projectUnavailable": "Project unavailable.",
    "sourceChanged": "Source changed. Try again.",
    "loadingSource": "Loading source…",
    "unavailable": "Data unavailable.",
    "unknown": "Not available",
    "project": "Project",
    "source": "Source",
    "wave": "Wave",
    "waveState": "Wave state",
    "transferredFiles": "Transferred files",
    "transferredData": "Transferred data",
    "failedFiles": "Failed files",
    "taskState": "Task state",
    "waitingTime": "Time waiting",
    "batchJob": "Batch job",
    "awsStatus": "AWS status",
    "lastPoll": "Last availability check",
    "pollCount": "Availability checks",
    "nextAttempt": "Next attempt",
    "outsideQueue": "Wave is not in the active queue.",
    "currentFailure": "Current failure",
    "queueMismatch": "Response does not match the global queue.",
    "reportMismatch": "Response does not match this wave’s restore report.",
    "attempt": "Attempt #{{id}}",
    "awsSubmission": "AWS submission",
    "batchExecution": "Batch execution",
    "attemptCounts": "{{accepted}}/{{expected}} accepted · {{failed}} failed",
    "pollState": "Availability check state",
    "requested": "Restore requested",
    "firstAvailable": "First object available",
    "lastAvailable": "Restore completed (observed by Raijin)",
    "unconfirmed": "Not yet confirmed",
    "restoreTime": "Restore time",
    "pendingFiles": "Restore requests pending delivery",
    "lastPendingExpiry": "Last expiration for undelivered files",
    "pendingExpiry": "Next expiration for undelivered files",
    "earliestExpiry": "First confirmed expiration in the wave",
    "latestExpiry": "Last confirmed expiration in the wave",
    "expiryNote": "Times are local. S3 reports expiration per object. The clock only considers files not yet delivered.",
    "restoreNotRequired": "AWS restore is not required for this wave.",
    "restoreRequired": "AWS restore required for {{count}} object(s).",
    "noEvidence": "No restore evidence in the report.",
    "window": "Restore window and monitoring",
    "pollError": "Availability check error",
    "attemptHistory": "Restore attempt history ({{count}})",
    "loadingQueue": "Reading the queue…",
    "preparingReport": "Preparing the report…",
    "allAvailable": "RESTORE 100% AVAILABLE",
    "partAvailable": "PARTIAL RESTORE: {{available}} / {{requested}} AVAILABLE",
    "availabilityChecks": "Availability polling",
    "lastCycle": "Last cycle",
    "cycleObjects": "{{count}} object(s) in {{duration}}",
    "total": "Total",
    "totalRequests": "{{count}} request(s) in {{duration}}",
    "throttleRetries": "Throttles/retries",
  };
  const copy = (key, values = {}) => {
    const translated = window.t?.('queuedRestore.' + key, values);
    if (translated && translated !== 'queuedRestore.' + key) return translated;
    return (defaults[key] || key).replace(/{{(\w+)}}/g, (_, name) => String(values[name] ?? ''));
  };
  const unavailable = selector => () => {
    const node = $(selector);
    if (!node.children.length) notice(selector,'unavailable');
  };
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
  let sourceNotice = null;
  const navigationErrors = new WeakMap();
  function navigationError(key) {
    const error = Error(copy(key)); navigationErrors.set(error,key); return error;
  }
  function navigationMessage(error) {
    const key = navigationErrors.get(error);
    return key ? copy(key) : String(error?.message ?? error ?? '');
  }
  function paintSourceButton() {
    const title = copy(opening ? 'opening' : 'goToSource');
    if (sourceButton.textContent !== title) sourceButton.textContent = title;
    const key = opening ? 'openingHelp' : destination ? 'sourceHelp' :
      liveData === undefined ? 'waitingSource' : 'sourceUnavailable';
    window.RaijinButtonTooltips?.set(sourceButton,{title,description:copy(key)});
  }
  function prepareSourceNotice(id,project) {
    const node = document.createElement('span');
    node.dataset.restoreSourceLoading = id; window.raijinExplicitLocale?.(node);
    node.textContent = copy('loadingSource');
    $('#source-summary').replaceChildren(node); sourceNotice = {id,project,node};
  }
  function paintSourceNotice() {
    if (!sourceNotice) return;
    const {id,project,node} = sourceNotice;
    if (!node.isConnected || node.parentElement !== $('#source-summary') ||
      String(selectedSource) !== id || String(window.raijinSelectedProjectId || '') !== project) {
      sourceNotice = null; return;
    }
    const text = copy('loadingSource');
    if (node.textContent !== text) node.textContent = text;
  }
  sourceButton.addEventListener('click', async () => {
    if (!visible() || !destination || opening || !canNavigate()) return;
    const token = generation, id = destination;
    const current = () => token === generation && visible() && id === destination && canNavigate();
    opening = true;
    sourceButton.disabled = true;
    paintSourceButton();
    try {
      // Queue is global. Resolve ownership by ID, never by display name.
      const findSource = () => sources.find(source => String(source.id) === id);
      if (!findSource() || sourceListState !== 'ready') {
        await loadSources({waitForSource:false});
        if (!current()) return;
      }
      const source = findSource();
      if (!source) throw navigationError('sourceUnavailable');
      const project = String(source.migration_project_id || '');
      const selector = $('#migration-project-select');
      const hasProject = () => [...selector.options].some(option => option.value === project);
      if (project && !hasProject()) {
        await window.raijinRefreshProjectCatalog();
        if (!current()) return;
        if (!hasProject()) throw navigationError('projectUnavailable');
      }
      if (String(findSource()?.migration_project_id || '') !== project || !findSource())
        throw navigationError('sourceChanged');
      closeWaveRestoreModal();
      showView('migrations',{load:false,scroll:false});
      if (String(selectedSource) !== id) {
        prepareSourceNotice(id,project);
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
        if (String(selectedSource) === id && String(window.raijinSelectedProjectId || '') === project &&
          error?.name !== 'AbortError') say(() => navigationMessage(error),true);
      });
      $('#source-select-trigger').focus({preventScroll:true});
      $('.source-inventory-heading').scrollIntoView({block:'start'});
    } catch (error) {
      if (current()) say(() => navigationMessage(error),true);
    } finally {
      if (token === generation) {
        opening = false;
        sourceButton.disabled = !destination;
        paintSourceButton();
      }
    }
  });
  function presenter() {
    const paints = [];
    function node(parent, tag, value) {
      const child = document.createElement(tag);
      window.raijinExplicitLocale?.(child);
      if (value !== undefined) child.textContent = String(value);
      parent.append(child); return child;
    }
    function dynamic(parent, tag, read) {
      const child = node(parent,tag);
      paints.push(() => {
        const text = String(read());
        if (child.textContent !== text) child.textContent = text;
      });
      return child;
    }
    return {node,dynamic,paint:() => paints.forEach(paint => paint())};
  }
  function identity(current,{languageOnly=false}={}) {
    const row = {...selected,...current};
    destination = Number.isSafeInteger(row.source_id) && row.source_id > 0 ? String(row.source_id) : null;
    sourceButton.hidden = !canNavigate();
    sourceButton.style.display = sourceButton.hidden ? 'none' : '';
    sourceButton.disabled = opening || !destination;
    paintSourceButton();
    if (languageOnly && identityPainter) { identityPainter(); return; }
    const view = presenter(), fragment = document.createDocumentFragment();
    for (const [index,[key,read]] of [
      ['project',() => row.project_name || copy('unknown')],
      ['source',() => row.source_name || copy('unknown')],
      ['wave',() => '(' + wave + ') ' + (row.wave_name || copy('unknown'))],
    ].entries()) {
      if (index) fragment.append(document.createElement('br'));
      view.dynamic(fragment,'b',() => copy(key) + ':'); fragment.append(' ');
      view.dynamic(fragment,'span',read).dataset.restoreIdentity = key;
    }
    view.paint();
    const target = $('#queued-restore-identity');
    target.style.overflowWrap = 'anywhere';
    target.replaceChildren(fragment); identityPainter = view.paint;
  }
  const pair = (done,total,format) => Number.isFinite(done) && total > 0
    ? format(done) + ' / ' + format(total) : '';
  const failed = state => ['FAILED','RESTORE_REQUEST_FAILED','TRANSFERRED_WITH_ERRORS','VERIFICATION_FAILED'].includes(state);
  function expiryText(untimed) {
    const key = 'restoreMonitor.' + (untimed ? 'expiryUntimed' : 'expiryUnknown');
    const translated = window.t?.(key);
    return translated && translated !== key ? translated : untimed ?
      'Intelligent-Tiering: no temporary expiration.' : 'Restore expiration is not confirmed yet.';
  }
  function renderLive(current,{languageOnly=false}={}) {
    markPriority(current);
    identity(current,{languageOnly});
    if (languageOnly && livePainter) { livePainter(); return; }
    const row = {...selected,...current}, restore = current?.restore || {};
    const restoreTask = ['SUBMIT_BATCH_RESTORE','POLL_RESTORE'].includes(current?.task_kind);
    const view = presenter(), fragment = document.createDocumentFragment();
    if (!current && !selected) view.dynamic(fragment,'p',() => copy('outsideQueue')).className = 'hint';
    const grid = document.createDocumentFragment();
    function metric(key,read) {
      const first = read();
      if (!first || first === '—') return;
      const card = view.node(grid,'div'); card.className = 'metric'; card.dataset.restoreMetric = key;
      Object.assign(card.style,{minWidth:'0',overflowWrap:'anywhere'});
      view.dynamic(card,'span',() => copy(key)); view.dynamic(card,'b',read);
    }
    metric('waveState',() => row.status);
    metric('transferredFiles',() => pair(row.transferred_files,row.total_files,fmt));
    metric('transferredData',() => pair(row.transferred_bytes,row.total_bytes,bytes));
    metric('failedFiles',() => row.failed_files > 0 ? fmt(row.failed_files) : '');
    metric('taskState',() => current?.task_state);
    metric('waitingTime',() => restoreTask && current.task_state === 'READY' && restore.waiting_seconds > 0
      ? duration(restore.waiting_seconds) : '');
    if (grid.childNodes.length) {
      const host = view.node(fragment,'div'); host.className = 'grid'; host.append(grid);
    }
    function field(key,read) {
      const first = read();
      if (!first || first === '—') return;
      const item = view.node(fragment,'div'); item.dataset.restoreField = key;
      item.style.overflowWrap = 'anywhere';
      view.dynamic(item,'b',() => copy(key) + ':'); item.append(' '); view.dynamic(item,'span',read);
    }
    const pending = selected?.expiry_window, first = selected?.expiry_clock?.expires_at;
    const untimed = pending?.pending_files > 0 && pending.untimed_files === pending.pending_files;
    field('pendingFiles',() => pending?.pending_files > 0 ? fmt(pending.pending_files) + ' · ' + bytes(pending.pending_bytes) : '');
    field('pendingExpiry',() => first ? when(first) : pending?.pending_files > 0 ? expiryText(untimed) : '');
    field('lastPendingExpiry',() => pending?.last_expires_at !== first ? when(pending?.last_expires_at) : '');
    field('batchJob',() => restore.batch_job_id);
    field('awsStatus',() => restore.batch_status);
    field('lastPoll',() => when(restore.last_poll_at));
    field('pollCount',() => restore.poll_count > 0 ? fmt(restore.poll_count) : '');
    field('nextAttempt',() => restoreTask && current.task_state === 'READY' ? when(restore.next_attempt_at) : '');
    if (restore.requested_objects > 0 && Number.isFinite(restore.available_objects)) {
      const complete = restore.available_objects >= restore.requested_objects;
      view.dynamic(fragment,'span',() => copy(complete ? 'allAvailable' : 'partAvailable',{
        available:fmt(restore.available_objects),requested:fmt(restore.requested_objects),
      })).className = 'restore-availability ' + (complete ? 'complete' : 'partial');
    }
    const pollingRoot = view.node(fragment,'div'); pollingRoot.id = 'restore-live-polling';
    const pollingData = restore.availability_polling;
    if (pollingData && (pollingData.head_requests > 0 || pollingData.last_checked_objects > 0 || pollingData.throttle_retries > 0)) {
      const line = view.node(pollingRoot,'p'); line.className = 'hint';
      view.dynamic(line,'b',() => copy('availabilityChecks') + ':'); line.append(' ');
      view.node(line,'span',pollingData.method || 'HeadObject'); line.append(' · ');
      view.dynamic(line,'b',() => copy('lastCycle') + ':'); line.append(' ');
      view.dynamic(line,'span',() => copy('cycleObjects',{count:fmt(pollingData.last_checked_objects || 0),
        duration:duration(pollingData.last_elapsed_seconds || 0)})); line.append(' · ');
      view.dynamic(line,'b',() => copy('total') + ':'); line.append(' ');
      view.dynamic(line,'span',() => copy('totalRequests',{count:fmt(pollingData.head_requests || 0),
        duration:duration(pollingData.elapsed_seconds || 0)}));
      if (Number(pollingData.throttle_retries || 0)) {
        line.append(' · '); view.dynamic(line,'b',() => copy('throttleRetries') + ':'); line.append(' ');
        view.dynamic(line,'span',() => fmt(pollingData.throttle_retries));
      }
    }
    if (restore.last_error && (failed(row.status) || failed(current?.task_state))) {
      const error = view.node(fragment,'p'); error.className = 'error'; error.style.overflowWrap = 'anywhere';
      view.dynamic(error,'b',() => copy('currentFailure') + ':'); error.append(' ');
      view.node(error,'span',restore.last_error);
    }
    function paint() {
      view.paint();
      const fallback = $('#restore-report-polling');
      if (fallback) fallback.hidden = Boolean(pollingRoot.firstElementChild);
    }
    view.paint();
    const target = $('#queued-restore-live');
    delete target.dataset.restoreNotice;
    target.replaceChildren(fragment); livePainter = paint;
    paint();
  }
  const live = RaijinPanelReads.create({
    ...options, path: '/api/transfer-queue', target: '#queued-restore-live',
    onError: unavailable('#queued-restore-live'),
    prepare: queue => {
      if (!Array.isArray(queue?.waves) || queue.project_id != null)
        throw Error(copy('queueMismatch'));
      return queue.waves.find(item => item.wave_id === wave) || null;
    },
    render: data => { renderLive(data); liveData = data; },
  });
  const report = RaijinPanelReads.create({
    ...options, path: () => '/api/waves/' + wave + '/report', target: '#queued-restore-report',
    onError: unavailable('#queued-restore-report'),
    prepare: data => {
      if (data?.wave_id !== wave || !Array.isArray(data.restore_attempts))
        throw Error(copy('reportMismatch'));
      return data;
    },
    render: data => { renderReport(data); reportData = data; },
  });
  function renderReport(data,{languageOnly=false}={}) {
    const target = $('#queued-restore-report');
    if (languageOnly && reportPainter) { markPriority(data); reportPainter(); return; }
    const earlier = target.querySelector('details');
    const expanded = earlier?.open;
    const focused = earlier?.querySelector('summary') === document.activeElement;
    const fragment = document.createDocumentFragment(), paints = [];
    function node(parent, tag, text) {
      const child = document.createElement(tag);
      window.raijinExplicitLocale?.(child);
      if (text !== undefined) child.textContent = String(text);
      parent.append(child); return child;
    }
    function dynamic(parent, tag, read) {
      const child = node(parent, tag);
      paints.push(() => {
        const text = String(read());
        if (child.textContent !== text) child.textContent = text;
      });
      return child;
    }
    function fact(parent, key, read) {
      const initial = read();
      if (!initial || initial === '—') return false;
      const row = node(parent, 'div');
      row.style.overflowWrap = 'anywhere';
      dynamic(row, 'b', () => copy(key) + ':'); row.append(' ');
      dynamic(row, 'span', read); return true;
    }
    const t = data.restore_timing || {}, requirement = data.restore_requirement;
    // A partial poll has last_available_at as well; keep the completion rule.
    const completed = t.requested_objects > 0 && t.available_objects === t.requested_objects
      && !(requirement?.archive_objects > t.requested_objects) && when(t.last_available_at) !== '—';
    const facts = document.createDocumentFragment();
    fact(facts,'pollState',() => data.polling?.state);
    fact(facts,'requested',() => when(t.requested_at));
    fact(facts,'firstAvailable',() => when(t.first_available_at));
    fact(facts,'lastAvailable',() => completed ? when(t.last_available_at) : t.requested_at ? copy('unconfirmed') : '');
    fact(facts,'restoreTime',() => completed && t.requested_at ? value(t.restore_elapsed_seconds,duration) : '');
    fact(facts,'earliestExpiry',() => when(t.earliest_expiry_at));
    fact(facts,'latestExpiry',() => t.latest_expiry_at !== t.earliest_expiry_at ? when(t.latest_expiry_at) : '');
    if (t.earliest_expiry_at || t.latest_expiry_at)
      dynamic(facts,'p',() => copy('expiryNote')).className = 'hint';
    const hasFacts = facts.childNodes.length > 0, hasAttempts = data.restore_attempts.length > 0;
    const note = requirement?.required === false && data.objects > 0 ? 'restoreNotRequired' :
      requirement?.required === true && Number.isFinite(requirement.archive_objects) ? 'restoreRequired' :
      !hasFacts && !hasAttempts ? 'noEvidence' : null;
    if (note) dynamic(fragment,'p',() => copy(note,{count:fmt(requirement?.archive_objects)})).className = 'hint';
    if (hasFacts) {
      dynamic(fragment,'h3',() => copy('window'));
      fragment.append(facts);
    }
    const fallback = node(fragment,'div'); fallback.id = 'restore-report-polling';
    const pollingData = data.polling;
    if (pollingData && (pollingData.head_requests > 0 || pollingData.last_checked_objects > 0 || pollingData.throttle_retries > 0)) {
      const line = node(fallback,'p'); line.className = 'hint';
      dynamic(line,'b',() => copy('availabilityChecks') + ':'); line.append(' ');
      node(line,'span',pollingData.method || 'HeadObject'); line.append(' · ');
      dynamic(line,'b',() => copy('lastCycle') + ':'); line.append(' ');
      dynamic(line,'span',() => copy('cycleObjects',{count:fmt(pollingData.last_checked_objects || 0),
        duration:duration(pollingData.last_elapsed_seconds || 0)})); line.append(' · ');
      dynamic(line,'b',() => copy('total') + ':'); line.append(' ');
      dynamic(line,'span',() => copy('totalRequests',{count:fmt(pollingData.head_requests || 0),
        duration:duration(pollingData.elapsed_seconds || 0)}));
      if (Number(pollingData.throttle_retries || 0)) {
        line.append(' · '); dynamic(line,'b',() => copy('throttleRetries') + ':'); line.append(' ');
        dynamic(line,'span',() => fmt(pollingData.throttle_retries));
      }
    }
    if (data.polling?.error && failed(data.polling.state)) {
      const error = node(fragment,'p'); error.className = 'error';
      error.style.overflowWrap = 'anywhere';
      dynamic(error,'b',() => copy('pollError') + ':'); error.append(' ');
      node(error,'span',data.polling.error);
    }
    if (hasAttempts) {
      const details = node(fragment,'details'); details.id = 'queued-restore-attempts';
      dynamic(details,'summary',() => copy('attemptHistory',{count:fmt(data.restore_attempts.length)}));
      const list = node(details,'ul');
      for (const attempt of data.restore_attempts) {
        const item = node(list,'li');
        item.style.overflowWrap = 'anywhere';
        dynamic(item,'b',() => copy('attempt',{id:fmt(attempt.id)})); item.append(' · ');
        dynamic(item,'span',() => copy('awsSubmission') + ':'); item.append(' ');
        node(item,'b',attempt.submission || '—');
        if (attempt.job_id) {
          item.append(' · '); dynamic(item,'span',() => copy('batchJob') + ':'); item.append(' ');
          node(item,'code',attempt.job_id);
        }
        item.append(document.createElement('br'));
        dynamic(item,'span',() => copy('batchExecution') + ':'); item.append(' ');
        node(item,'b',attempt.status || '—'); item.append(' · ');
        dynamic(item,'span',() => copy('attemptCounts',{accepted:value(attempt.succeeded,fmt),
          expected:value(attempt.expected,fmt),failed:value(attempt.failed,fmt)}));
        if (attempt.failure_summary) {
          item.append(document.createElement('br'));
          node(item,'small',attempt.failure_summary).className = 'error';
        }
      }
      details.open = Boolean(expanded);
    }
    const paint = () => {
      for (const render of paints) render();
      fallback.hidden = Boolean($('#restore-live-polling')?.firstElementChild);
    };
    paint();
    window.raijinRestoreTierProgress(fragment,data);
    delete target.dataset.restoreNotice;
    target.replaceChildren(fragment);
    reportPainter = paint;
    markPriority(data);
    if (focused) target.querySelector('details > summary')?.focus({preventScroll:true});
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
    paintSourceNotice();
    if (!visible()) return;
    $('#wave-restore-title').textContent = copy('title',{id:wave});
    markPriority(selected);
    $(modal).querySelector('.modal-close').textContent = copy('close');
    paintSourceButton();
    if (liveData !== undefined || selected) renderLive(liveData,{languageOnly:true});
    else identity(null,{languageOnly:true});
    if (reportData !== undefined) renderReport(reportData,{languageOnly:true});
    $(modal).querySelectorAll('[data-restore-notice]').forEach(node => {
      node.textContent = copy(node.dataset.restoreNotice);
    });
  }
  document.addEventListener('raijin:language-changed',localize);
  window.raijinI18nReady?.then(localize,() => {});
  function reset() {
    generation++;
    opening = false;
    destination = null;
    sourceButton.disabled = true;
    paintSourceButton();
    wave = null;
    selected = null;
    liveData = reportData = undefined;
    reportPainter = identityPainter = livePainter = null;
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
