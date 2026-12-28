/* One scoped request owns the whole board, including its existing renderer
   decorations. Closing/navigating revokes ownership, not just the HTTP signal.
   No polling, planner action, or second read for tooltips is introduced here. */
(() => {
  const modal = document.querySelector('#flight-board-modal');
  const target = document.querySelector('#flight-board-content');
  if (!modal || !target) return;
  let selection = null, selectionScope = null, visit = 0, opened = false, pending = null, confirmed = false, handledError = false;
  let invalidation = 0, readRevision = 0, observedRevision = 0;
  // One last successful board only: never show it for another context or
  // retain an unbounded collection of potentially large timelines.
  let lastBoard = null, failure = null;
  let publicationTimer = null, followPublication = false, publishedOnly = false;
  // Bind provenance to the exact response, never the last URL to resolve.
  // A promoted board's generated_at is the rendering clock, not publication.
  const publications = new WeakMap();
  window.RaijinFlightPublication = Object.freeze({
    record(data, headers) {
      const version = headers.get('X-Raijin-Read-Version');
      const at = headers.get('X-Raijin-Read-Computed-At');
      const state = headers.get('X-Raijin-Read-State');
      if (state || version || at) publications.set(data, {version, at, state});
    },
  });
  const provenance = data => {
    const publication = publications.get(data);
    const at = publication ? publication.at : data.generated_at;
    const english = window.raijinLocale?.() === 'en-US';
    if (typeof at !== 'string' || !Number.isFinite(Date.parse(at))
        || (publication && (!/^\d+$/.test(publication.version || '')
          || !['AVAILABLE','STALE'].includes(publication.state))))
      return english ? 'Timestamp unavailable' : 'Data indisponível';
    const stamp = new Date(at).toLocaleString(window.raijinLocale?.() || 'pt-BR');
    if (!publication) return english ? `Generated on ${stamp}` : `Gerada em ${stamp}`;
    const stale = publication.state === 'STALE' ? (english ? 'Outdated · ' : 'Desatualizada · ') : '';
    return stale + (english ? `Version ${publication.version} · published on ${stamp}`
      : `Versão ${publication.version} · publicada em ${stamp}`);
  };
  const selectedScope = () => selection?.path === '/api/flight-board'
    ? 'global'
    : JSON.stringify([String(selectedSource || ''), String(window.raijinSelectedProjectId || '')]);
  const contextKey = () => JSON.stringify([visit, selection?.path, selectedScope()]);
  const visible = () => opened && !modal.classList.contains('hidden');
  const tr = text => window.uiText?.(text) || text;
  const positive = value => Number.isSafeInteger(value) && value > 0;
  const verifiedPublication = data => {
    const info = publications.get(data);
    return info && ['AVAILABLE','STALE'].includes(info.state) && /^\d{1,19}$/.test(info.version)
      && Number.isFinite(Date.parse(info.at)) ? info : null;
  };
  const showStamp = (previous = false) => {
    const stamp = modal.querySelector('[data-flight-board-stamp]');
    if (!stamp || !confirmed || !lastBoard) return;
    const prefix = previous ? (window.raijinLocale?.() === 'en-US' ? 'Previous result · ' : 'Resultado anterior · ') : '';
    const point = verifiedPublication(lastBoard.data);
    const current = !previous && (point ? point.state === 'AVAILABLE'
      : !publications.has(lastBoard.data) && Number.isFinite(Date.parse(lastBoard.data.generated_at)));
    RaijinFreshness.present(stamp, current, prefix + provenance(lastBoard.data));
  };
  const notice = () => {
    let node = modal.querySelector('[data-flight-board-stale]');
    if (!visible() || !confirmed || invalidation <= observedRevision) { node?.remove(); return; }
    if (!node) {
      node = document.createElement('p'); node.className = 'hint'; node.dataset.flightBoardStale = '';
      node.setAttribute('role', 'status'); target.before(node);
    }
    if (!node.textContent) showStamp(true);
    const message = window.raijinLocale?.() === 'en-US'
      ? 'The timeline may have changed. Select Update to refresh it.'
      : 'A timeline pode ter mudado. Selecione Atualizar para consultar novamente.';
    if (node.textContent !== message) node.textContent = message;
  };
  const invalidate = () => { if (visible()) { invalidation++; notice(); } };
  const published = () => {
    if (!confirmed || selectionScope !== selectedScope() || lastBoard?.path !== selection?.path) return null;
    return verifiedPublication(lastBoard.data);
  };
  const cancelPublication = () => {
    clearTimeout(publicationTimer); publicationTimer = null; followPublication = false;
  };
  const schedulePublication = (version = null) => {
    if (!visible() || document.hidden) return;
    // During the initial read the route type isn't known yet. Check the
    // response headers only after the in-flight request has settled.
    if (pending) {
      // Keep only one hint. A resync, mixed versions or unrelated changes
      // cannot be acknowledged by one matching version header.
      const same = followPublication
        ? followPublication.version === version && followPublication.revision === invalidation - 1
        : invalidation === readRevision + 1;
      followPublication = {version: same ? version : null, revision: invalidation};
      return;
    }
    if (!published()) return;
    if (publicationTimer !== null) return;
    // Fixed window: bursts collapse without postponing the refresh forever.
    publicationTimer = setTimeout(() => {
      publicationTimer = null;
      if (visible() && !document.hidden && published() && !window.raijinUpdateSession?.active())
        void window.refreshFlightBoard({background:true, publishedOnly:true});
    }, 500);
  };
  const resync = () => { invalidate(); schedulePublication(); };
  function validateContext(context) {
    if (context?.path === '/api/flight-board' && typeof context.title === 'function'
        && ['loadingTitle', 'introduction', 'emptyMessage'].every(name => typeof context[name] === 'string'))
      return {kind:'global', id:null};
    const match = /^\/api\/flight-board\?(source_id|run_id|project_id)=([1-9][0-9]*)$/.exec(context?.path || '');
    if (!match || !positive(Number(match[2])) || typeof context.title !== 'function'
        || !['loadingTitle', 'introduction', 'emptyMessage'].every(name => typeof context[name] === 'string'))
      throw new TypeError('Invalid flight board context');
    return {kind: match[1], id: Number(match[2])};
  }
  const errorMessage = error => {
    const english = window.raijinLocale?.() === 'en-US';
    if (error.code === 'INVALID_TIMELINE') return english
      ? 'Incompatible timeline response.' : 'Resposta da timeline incompatível.';
    if (error.code === 'EMPTY_TIMELINE') return tr(selection.emptyMessage);
    if (error.code === 'INTERRUPTED_TIMELINE') return english
      ? 'Loading interrupted. Try again.' : 'Carregamento interrompido. Tente novamente.';
    if (error.status === 503 && error.code === 'FLIGHT_CAPTURE_INCOMPLETE')
      return english ? 'Full timeline coverage could not be confirmed.'
        : 'Não foi possível confirmar a cobertura completa da timeline.';
    if (error.status === 503 && error.code === 'FLIGHT_PRIVATE_PUBLICATION_STALE')
      return english
        ? 'Waiting for a new timeline publication.'
        : 'Aguardando uma nova publicação da timeline.';
    return error.message;
  };
  const renderBoard = data => {
    renderFlightBoardModal(data, selection.title(data), selection.introduction);
    target.querySelectorAll('.flight-board-chart,.flight-board-table-wrap')
      .forEach(node => node.dataset.preserveScroll = '');
  };
  const previousNote = () => {
    const note = document.createElement('p');
    note.className = 'hint'; note.dataset.flightBoardPrevious = '';
    note.setAttribute('role','status');
    const timestamp = provenance(lastBoard.data);
    note.textContent = window.raijinLocale?.() === 'en-US'
      ? `Previous result · ${timestamp}; ${failure ? 'update unavailable.' : 'checking for updates.'}`
      : `Resultado anterior · ${timestamp}; ${failure ? 'atualização indisponível.' : 'verificando atualizações.'}`;
    target.prepend(note);
  };
  const denied = error => [401,403,404].includes(error?.status)
    || ['AUTH_REQUIRED','PASSWORD_CHANGE_REQUIRED'].includes(error?.code);
  const unavailable = () => window.raijinLocale?.() === 'en-US' ? 'Timeline unavailable' : 'Timeline indisponível';
  const reader = RaijinPanelReads.create({
    errorMessage,
    path: () => publishedOnly
      ? selection.path + (selection.path.includes('?') ? '&' : '?') + 'published_only=true'
      : selection.path, target: '#flight-board-content', contextKey, visible,
    asyncPreparation: true, managedRead: true, priority: 2,
    onResume: () => window.refreshFlightBoard({background:true, publishedOnly:publishedOnly || Boolean(published())}),
    prepare: data => {
      const {kind, id} = validateContext(selection);
      if ((publishedOnly && !verifiedPublication(data))
          || !data || !Array.isArray(data.waves) || data.waves.length > 500
          || data.waves.some(wave => !wave || !positive(wave.wave_id))
          || new Set(data.waves.map(wave => wave.wave_id)).size !== data.waves.length
          || kind === 'source_id' && data.source_id !== id
          || kind === 'project_id' && data.project_id !== id
          || kind === 'global' && (data.source_id != null || data.project_id != null)
          || kind === 'run_id' && data.waves.some(wave => wave.pipeline_run_id !== id))
        throw Object.assign(new Error(), {code:'INVALID_TIMELINE'});
      if (!data.waves.length) throw Object.assign(new Error(), {code:'EMPTY_TIMELINE'});
      return data;
    },
    // A response clock alone cannot remove focus/scroll or rebuild a chart.
    // Actual phase clocks, forecasts and publication metadata remain compared.
    fingerprint: ({generated_at, ...data}) => data,
    render: renderBoard,
    after: data => {
      failure = null;
      confirmed = true;
      lastBoard = {scope: selectedScope(), path: selection.path, data};
      let stamp = modal.querySelector('[data-flight-board-stamp]');
      if (!stamp) {
        stamp = document.createElement('small'); stamp.dataset.flightBoardStamp = '';
        target.before(stamp);
      }
      observedRevision = readRevision;
      const info = verifiedPublication(data);
      if (followPublication && info?.state === 'AVAILABLE'
          && followPublication.version === info.version && followPublication.revision === invalidation) {
        observedRevision = invalidation;
        followPublication = false;
      }
      showStamp(invalidation > observedRevision);
      notice();
    },
    onError: error => {
      failure = error;
      handledError = true;
      // A protected 503 identifies a published route even before the first
      // successful response. A retry must not start a live aggregation if
      // that route is disabled during backoff. Manual refresh can opt in.
      if (error.status === 503 && (error.code === 'FLIGHT_CAPTURE_INCOMPLETE'
          || error.code === 'FLIGHT_READ_UNAVAILABLE' || error.code?.startsWith?.('FLIGHT_PRIVATE_')))
        publishedOnly = true;
      if (denied(error)) {
        // A denied or removed scope is not a temporary preparation delay.
        cancelPublication();
        lastBoard = null; confirmed = false; ++visit;
        reader.scopeChanged();
        document.querySelector('#flight-board-title').textContent = unavailable();
        modal.querySelector('[data-flight-board-stamp]')?.remove();
        notice();
        pending = null; setFlightBoardRefreshBusy(false); target.setAttribute('aria-busy', 'false');
      }
      showStamp(true);
      const previous = target.querySelector('[data-flight-board-previous]');
      if (previous) { previous.remove(); previousNote(); }
      if (!confirmed) renderFlightBoardLoadError(errorMessage(error));
    },
  });
  const closeBase = closeFlightBoardModal;
  function discard({close = false} = {}) {
    failure = null;
    cancelPublication(); publishedOnly = false;
    ++visit; opened = false; pending = null; selection = null; selectionScope = null; confirmed = false; handledError = false;
    invalidation = 0; readRevision = 0; observedRevision = 0; notice();
    reader.reset(); reader.scopeChanged();
    modal.querySelector('[data-flight-board-stamp]')?.remove();
    modal.querySelector('[data-panel-read-error="#flight-board-content"]')?.remove();
    setFlightBoardRefreshBusy(false); target.setAttribute('aria-busy', 'false');
    if (close) closeBase();
  }
  window.loadFlightBoard = function(context, {initial = false, background = false, publishedOnly: guarded = false} = {}) {
    validateContext(context);
    if (visible() && selectionScope === selectedScope() && selection?.path === context.path && pending) return pending;
    cancelPublication(); publishedOnly = guarded;
    if (!visible() || selectionScope !== selectedScope() || selection?.path !== context.path || initial) {
      ++visit; reader.reset(); selection = context; selectionScope = selectedScope();
      opened = true; confirmed = false; handledError = false; failure = null;
      invalidation = 0; readRevision = 0; observedRevision = 0; notice();
      reader.scopeChanged();
      modal.querySelector('[data-flight-board-stamp]')?.remove();
      modal.querySelector('[data-panel-read-error="#flight-board-content"]')?.remove();
      openFlightBoardLoading(context.loadingTitle);
      if (lastBoard?.scope === selectionScope && lastBoard.path === context.path) {
        renderBoard(lastBoard.data);
        previousNote(); confirmed = true;
      }
    } else selection = context;
    const currentVisit = visit;
    handledError = false;
    setFlightBoardRefreshBusy(true); target.setAttribute('aria-busy', 'true');
    const firstFrame = initial ? new Promise(resolve => requestAnimationFrame(resolve)) : Promise.resolve();
    pending = firstFrame.then(() => {
      if (currentVisit !== visit || !visible()) return false;
      const startRead = () => { readRevision = invalidation; };
      startRead();
      // Retain a publication arriving during backoff, even if the previous
      // response was malformed and did not itself schedule a network retry.
      return reader.load({background, afterCurrent: guarded ? startRead : null});
    })
      .then(ok => {
        if (!ok && currentVisit === visit && visible() && !confirmed && !handledError) {
          failure = {code:'INTERRUPTED_TIMELINE'};
          renderFlightBoardLoadError(errorMessage(failure));
        }
        return ok;
      }).finally(() => {
        if (currentVisit === visit) {
          pending = null; setFlightBoardRefreshBusy(false); target.setAttribute('aria-busy', 'false');
          if (followPublication) { followPublication = false; schedulePublication(); }
        }
      });
    return pending;
  };
  window.refreshFlightBoard = function(options = {}) {
    return selection && visible() ? loadFlightBoard(selection, options) : Promise.resolve(false);
  };
  window.closeFlightBoardModal = function() { discard({close: true}); };
  document.addEventListener('raijin:operation-change', event => {
    if (!visible() || !selection) return;
    const change = event.detail || {}, topics = Array.isArray(change.topics) ? change.topics : [];
    if (change.kind === 'FLIGHT_BOARD_PUBLISHED') {
      const {kind, id} = validateContext(selection);
      const family = {global:'flight-global',source_id:'flight-source',run_id:'flight-run',project_id:'flight-project'}[kind];
      if (change.family === family && change.scope_id === String(id ?? 0)) {
        const info = published();
        if (info?.state === 'AVAILABLE' && change.version === info.version) return;
        invalidate();
        if (typeof change.version === 'string' && /^\d{1,19}$/.test(change.version))
          schedulePublication(change.version);
      }
      return;
    }
    if (change.kind !== 'RESYNC' && !topics.some(topic => ['waves','queue','tasks','sources'].includes(topic))) return;
    const {kind, id} = validateContext(selection);
    if (kind === 'source_id' && change.source_id != null && Number(change.source_id) !== id) return;
    if (kind === 'project_id' && change.migration_project_id != null && Number(change.migration_project_id) !== id) return;
    // The database listener can reconnect while the browser SSE stays open.
    // Recover missed publications under the same guard as a new stream.
    if (change.kind === 'RESYNC') return resync();
    invalidate();
  });
  document.addEventListener('raijin:flight-board-resync', resync);
  document.addEventListener('visibilitychange', () => {
    if (document.hidden) cancelPublication(); else resync();
  });
  // Generic Escape/closeModal paths must revoke the same visit as the button.
  new MutationObserver(() => {
    if (opened && modal.classList.contains('hidden')) discard();
  }).observe(modal, {attributes: true, attributeFilter: ['class']});
  document.addEventListener('raijin:language-changed', () => {
    if (!visible() || !selection) return;
    if (selectionScope !== selectedScope()) return discard({close:true});
    // Locale is presentation only. Reuse the same visit, request and publication.
    const controls = () => [...target.querySelectorAll('button,summary,[tabindex]')];
    const focus = controls().indexOf(document.activeElement);
    const scrollers = () => [target, ...target.querySelectorAll('[data-preserve-scroll]')];
    const positions = scrollers().map(node => [node.scrollLeft, node.scrollTop]);
    const expanded = [...target.querySelectorAll('details')].map(node => node.open);
    if (confirmed && lastBoard?.scope === selectionScope && lastBoard.path === selection.path) {
      const retained = target.querySelector('[data-flight-board-previous]');
      renderBoard(lastBoard.data);
      if (retained) previousNote();
      showStamp(Boolean(failure || retained) || invalidation > observedRevision);
      notice();
    } else if (failure) {
      document.querySelector('#flight-board-title').textContent = denied(failure) ? unavailable() : selection.loadingTitle;
      renderFlightBoardLoadError(errorMessage(failure));
    } else openFlightBoardLoading(selection.loadingTitle);
    setFlightBoardRefreshBusy(Boolean(pending));
    reader.localizeNotices();
    target.querySelectorAll('details').forEach((node,i) => { if (i < expanded.length) node.open = expanded[i]; });
    if (focus >= 0) controls()[focus]?.focus({preventScroll:true});
    scrollers().forEach((node,i) => { if (positions[i]) [node.scrollLeft,node.scrollTop] = positions[i]; });
  });
  for (const name of ['raijin:source-changed', 'raijin:project-changed'])
    document.addEventListener(name, () => {
      if (opened && selection?.path !== '/api/flight-board') discard({close:true});
    });
})();
