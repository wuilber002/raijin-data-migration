/* One scoped request owns the whole board, including its existing renderer
   decorations. Closing/navigating revokes ownership, not just the HTTP signal.
   No polling, planner action, or second read for tooltips is introduced here. */
(() => {
  const modal = document.querySelector('#flight-board-modal');
  const target = document.querySelector('#flight-board-content');
  if (!modal || !target) return;
  let selection = null, selectionScope = null, visit = 0, opened = false, pending = null, confirmed = false, handledError = false;
  // One last successful board only: never show it for another context or
  // retain an unbounded collection of potentially large timelines.
  let lastBoard = null;
  const selectedScope = () => JSON.stringify([String(selectedSource || ''),
    String(window.raijinSelectedProjectId || ''), window.raijinLocale?.() || 'pt-BR']);
  const contextKey = () => JSON.stringify([visit, selection?.path, selectedScope()]);
  const visible = () => opened && !modal.classList.contains('hidden');
  const tr = text => window.uiText?.(text) || text;
  const positive = value => Number.isSafeInteger(value) && value > 0;
  function validateContext(context) {
    const match = /^\/api\/flight-board\?(source_id|run_id|project_id)=([1-9][0-9]*)$/.exec(context?.path || '');
    if (!match || !positive(Number(match[2])) || typeof context.title !== 'function'
        || !['loadingTitle', 'introduction', 'emptyMessage'].every(name => typeof context[name] === 'string'))
      throw new TypeError('Invalid flight board context');
    return {kind: match[1], id: Number(match[2])};
  }
  const reader = RaijinPanelReads.create({
    path: () => selection.path, target: '#flight-board-content', contextKey, visible,
    asyncPreparation: true, managedRead: true, priority: 2,
    prepare: data => {
      const {kind, id} = validateContext(selection);
      if (!data || !Array.isArray(data.waves) || data.waves.length > 500
          || data.waves.some(wave => !wave || !positive(wave.wave_id))
          || new Set(data.waves.map(wave => wave.wave_id)).size !== data.waves.length
          || kind === 'source_id' && data.source_id !== id
          || kind === 'project_id' && data.project_id !== id
          || kind === 'run_id' && data.waves.some(wave => wave.pipeline_run_id !== id))
        throw new Error(window.raijinLocale?.() === 'en-US'
          ? 'Incompatible timeline response.' : 'Resposta da timeline incompatível.');
      if (!data.waves.length) throw new Error(tr(selection.emptyMessage));
      return data;
    },
    // A response clock alone cannot remove focus/scroll or rebuild a chart.
    // Actual phase clocks, forecasts and publication metadata remain compared.
    fingerprint: ({generated_at, ...data}) => data,
    render: data => renderFlightBoardModal(data, selection.title(data), selection.introduction),
    after: data => {
      confirmed = true;
      lastBoard = {scope: selectedScope(), path: selection.path, data, observedAt: Date.now()};
    },
    onError: error => {
      handledError = true;
      const previous = target.querySelector('[data-flight-board-previous]');
      if (previous) previous.textContent = previous.textContent.replace(
        window.raijinLocale?.() === 'en-US' ? 'checking for updates.' : 'verificando atualizações.',
        window.raijinLocale?.() === 'en-US' ? 'update unavailable.' : 'atualização indisponível.');
      if (!confirmed) renderFlightBoardLoadError(error.message);
    },
  });
  const closeBase = closeFlightBoardModal;
  function discard({close = false} = {}) {
    ++visit; opened = false; pending = null; selection = null; selectionScope = null; confirmed = false; handledError = false;
    reader.reset(); reader.scopeChanged();
    modal.querySelector('[data-panel-read-error="#flight-board-content"]')?.remove();
    setFlightBoardRefreshBusy(false); target.setAttribute('aria-busy', 'false');
    if (close) closeBase();
  }
  window.loadFlightBoard = function(context, {initial = false, background = false} = {}) {
    validateContext(context);
    if (visible() && selectionScope === selectedScope() && selection?.path === context.path && pending) return pending;
    if (!visible() || selectionScope !== selectedScope() || selection?.path !== context.path || initial) {
      ++visit; reader.reset(); selection = context; selectionScope = selectedScope();
      opened = true; confirmed = false; handledError = false;
      reader.scopeChanged();
      modal.querySelector('[data-panel-read-error="#flight-board-content"]')?.remove();
      openFlightBoardLoading(context.loadingTitle);
      if (lastBoard?.scope === selectionScope && lastBoard.path === context.path) {
        renderFlightBoardModal(lastBoard.data, context.title(lastBoard.data), context.introduction);
        const note = document.createElement('p');note.className='hint';note.dataset.flightBoardPrevious='';
        note.setAttribute('role','status');
        const timestamp = new Date(lastBoard.observedAt).toLocaleString(window.raijinLocale?.() || 'pt-BR');
        note.textContent = window.raijinLocale?.() === 'en-US'
          ? `Previous result from ${timestamp}; checking for updates.`
          : `Resultado anterior de ${timestamp}; verificando atualizações.`;
        target.prepend(note);confirmed = true;
      }
    } else selection = context;
    const currentVisit = visit;
    handledError = false;
    setFlightBoardRefreshBusy(true); target.setAttribute('aria-busy', 'true');
    const firstFrame = initial ? new Promise(resolve => requestAnimationFrame(resolve)) : Promise.resolve();
    pending = firstFrame.then(() => currentVisit === visit && visible() ? reader.load({background}) : false)
      .then(ok => {
        if (!ok && currentVisit === visit && visible() && !confirmed && !handledError)
          renderFlightBoardLoadError(window.raijinLocale?.() === 'en-US'
            ? 'Loading interrupted. Try again.' : 'Carregamento interrompido. Tente novamente.');
        return ok;
      }).finally(() => {
        if (currentVisit === visit) {
          pending = null; setFlightBoardRefreshBusy(false); target.setAttribute('aria-busy', 'false');
        }
      });
    return pending;
  };
  window.refreshFlightBoard = function(options = {}) {
    return selection && visible() ? loadFlightBoard(selection, options) : Promise.resolve(false);
  };
  window.closeFlightBoardModal = function() { discard({close: true}); };
  // Generic Escape/closeModal paths must revoke the same visit as the button.
  new MutationObserver(() => {
    if (opened && modal.classList.contains('hidden')) discard();
  }).observe(modal, {attributes: true, attributeFilter: ['class']});
  for (const name of ['raijin:source-changed', 'raijin:project-changed', 'raijin:language-changed'])
    document.addEventListener(name, () => { if (opened) discard({close: true}); });
})();
