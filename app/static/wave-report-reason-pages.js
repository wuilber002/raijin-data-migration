/* Bounded detail navigation; never starts report consolidation or a cloud job. */
(() => {
  'use strict';
  const HISTORY_LIMIT = 20;
  const text = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const visible = (root, modal) => root.isConnected && !modal?.classList.contains('hidden');
  function reasonRows(items) {
    const fragment = document.createDocumentFragment();
    for (const reason of items) {
      if (!reason || typeof reason.code !== 'string' || typeof reason.message !== 'string' ||
        !Number.isFinite(reason.count) || !Array.isArray(reason.sample_keys) ||
        reason.sample_keys.length > 3 || reason.sample_keys.some(key => typeof key !== 'string')) {
        throw Error(text('Página inválida.', 'Invalid page.'));
      }
      const row = document.createElement('tr');
      for (const [index, value] of [reason.code, reason.http_status || '—',
        typeof fmt === 'function' ? fmt(reason.count) : String(reason.count), reason.message].entries()) {
        const cell = document.createElement('td');
        if (index === 0) {
          const code = document.createElement('code'); code.textContent = String(value); cell.append(code);
        } else cell.textContent = String(value ?? '');
        row.append(cell);
      }
      const samples = document.createElement('td');
      for (const key of reason.sample_keys || []) {
        if (samples.childNodes.length) samples.append(document.createElement('br'));
        const code = document.createElement('code'); code.textContent = key; samples.append(code);
      }
      if (!samples.childNodes.length) samples.textContent = '—';
      row.append(samples);
      window.raijinDecorateRestoreReasonRow?.(row,reason);
      fragment.append(row);
    }
    return fragment;
  }
  function attach(data, options = {}) {
    const pagination = data.restore_diagnosis?.reason_pagination;
    if (!pagination?.next) return;
    const wave = Number(data.wave_id), attempt = Number(pagination.attempt_id);
    const limit = Number(pagination.limit), initial = data.restore_diagnosis.reasons;
    if (!Number.isSafeInteger(wave) || wave < 1 || !Number.isSafeInteger(attempt) || attempt < 1 ||
      !Number.isInteger(limit) || limit < 1 || limit > 100 || !Array.isArray(initial) || initial.length > limit) return;
    const content = options.content || document.querySelector('#wave-report-content');
    const root = options.root || content?.querySelector('.restore-diagnosis');
    const body = root?.querySelector('tbody'), modal = options.modal || document.querySelector('#wave-report-modal');
    const isVisible = () => visible(root, modal) && (!options.isVisible || options.isVisible());
    if (!body || root.dataset.reasonPages) return;
    root.dataset.reasonPages = 'true';
    const first = {items: initial, after: null, next: pagination.next, number: 1};
    const state = {current: first, history: [], busy: false, changed: false, controller: null, ticket: 0};
    function cancel() { state.ticket++; state.controller?.abort(); state.controller = null; state.busy = false; }
    const toolbar = document.createElement('div'); toolbar.className = 'row wave-report-reason-pages';
    const hint = document.createElement('p'); hint.className = 'hint wave-report-reason-page-status';
    hint.setAttribute('role', 'status');
    function button(label, action) {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary';
      node.textContent = label; node.addEventListener('click', action); toolbar.append(node); return node;
    }
    const start = button(text('Início', 'First'), () => {
      if (state.busy) return; state.current = first; state.history = []; render();
    });
    const previous = button(text('Anterior', 'Previous'), () => navigate('previous'));
    const next = button(text('Próxima página de motivos', 'Next reason page'), () => navigate('next'));
    button(text('Baixar página JSON', 'Download page JSON'), () => {
      const current = state.current;
      const blob = new Blob([JSON.stringify({wave_id: wave, attempt_id: attempt, page: current.number,
        items: current.items, next: current.next}, null, 2)], {type: 'application/json'});
      const url = URL.createObjectURL(blob), link = document.createElement('a');
      link.href = url; link.download = `wave-${wave}-attempt-${attempt}-reasons-page-${current.number}.json`;
      link.click(); setTimeout(() => URL.revokeObjectURL(url), 0);
    });
    const reload = button(text('Reabrir relatório', 'Reopen report'), async () => {
      if (state.busy || typeof report !== 'function') return;
      state.busy = true; controls();
      try {
        const path = `/api/waves/${wave}/report`;
        // Explicit refresh rereads the publication rather than a brief API
        // promise cache; leave unrelated panels' cache entries untouched.
        if (typeof apiReadCache !== 'undefined') apiReadCache.delete(
          typeof projectScopedPath === 'function' ? projectScopedPath(path) : path);
        await report(wave);
      } catch (error) {
        if (root.isConnected) hint.textContent = error.message;
      } finally {
        state.busy = false; if (root.isConnected) controls();
      }
    });
    root.append(hint, toolbar);
    const download = content.querySelector(`a[download="wave-${wave}-report.json"]`);
    if (download) {
      download.textContent = text('Baixar relatório JSON (página inicial)', 'Download report JSON (first page)');
      download.title = text('Inclui a página inicial e os cursores de continuação.', 'Includes the first page and continuation cursors.');
    }
    function controls() {
      start.disabled = state.busy || state.changed || state.current.number === 1;
      previous.disabled = state.busy || state.changed || !state.history.length;
      previous.title = !state.history.length && state.current.number > 1 ?
        text('Use Início para voltar às primeiras páginas.', 'Use First to return to earlier pages.') : '';
      next.disabled = state.busy || state.changed || !state.current.next;
      reload.disabled = state.busy;
    }
    function render(rows = reasonRows(state.current.items)) {
      body.replaceChildren(rows);
      hint.textContent = `${text('Página', 'Page')} ${state.current.number} · ${state.current.items.length} ` +
        text('motivo(s). A navegação não altera os totais do diagnóstico.', 'reason(s). Paging does not change diagnostic totals.') +
        (state.current.next ? '' : ` ${text('Última página.', 'Last page.')}`);
      controls();
    }
    async function navigate(direction) {
      if (state.busy || state.changed || !isVisible()) return;
      const target = direction === 'previous' ? state.history.at(-1) :
        {after: state.current.next, number: state.current.number + 1};
      if (!target || direction === 'next' && !target.after) return;
      if (target.after === null) {
        state.history.pop(); state.current = first; render(); return;
      }
      state.busy = true; state.controller = new AbortController(); controls();
      const own = ++state.ticket;
      const prior = hint.textContent;
      state.controller.signal.addEventListener('abort', () => { hint.textContent = prior; }, {once: true});
      hint.textContent = text('Carregando página de motivos…', 'Loading reason page…');
      const done = window.RaijinPanelReads?.progress?.(hint, state.controller.signal) || (() => {});
      try {
        const query = new URLSearchParams({cursor: target.after, limit: String(limit)});
        const path = `/api/waves/${wave}/restore-attempts/${attempt}/reasons?${query}`;
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: state.controller.signal, managedRead: true, visible: isVisible})
          : await api(path, {signal: state.controller.signal, readTimeoutMs: 0});
        if (own !== state.ticket || !isVisible()) return;
        if (!Array.isArray(result.items) || result.items.length > limit ||
          (result.next !== null && typeof result.next !== 'string')) throw Error(text('Página inválida.', 'Invalid page.'));
        const rows = reasonRows(result.items); // Validate before changing the current page or its history.
        if (direction === 'previous') state.history.pop();
        else {
          state.history.push({after: state.current.after, number: state.current.number});
          if (state.history.length > HISTORY_LIMIT) state.history.shift();
        }
        state.current = {...target, items: result.items, next: result.next}; render(rows);
      } catch (error) {
        if (own !== state.ticket || !isVisible() || error.name === 'AbortError') return;
        state.changed = error.status === 409;
        hint.textContent = `${text('Página', 'Page')} ${state.current.number} · ` + error.message + (state.changed ?
          ` ${text('Reabra o relatório para consultar a nova evidência.', 'Reopen the report to read the new evidence.')}` : '');
      } finally {
        done();
        if (own === state.ticket) {
          const aborted = state.controller?.signal.aborted;
          state.busy = false; state.controller = null;
          if (root.isConnected) { if (aborted) render(); else controls(); }
        }
      }
    }
    const observer = new MutationObserver(() => {
      if (!isVisible()) { cancel(); if (root.isConnected) controls(); }
      if (!root.isConnected) observer.disconnect();
    });
    observer.observe(content, {childList: true, subtree: true});
    if (modal) observer.observe(modal, {attributes: true, attributeFilter: ['class']});
    if (options.visibilityRoot) observer.observe(options.visibilityRoot, {attributes: true, attributeFilter: ['open']});
    render();
    return {cancel};
  }
  window.RaijinWaveReportReasonPages = {attach, reasonRows};
  const original = window.renderRestoreDiagnosis;
  if (typeof original === 'function') window.renderRestoreDiagnosis = function(data) { original(data); attach(data); };
})();
