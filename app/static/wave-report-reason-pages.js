/* Bounded detail navigation; never starts report consolidation or a cloud job. */
(() => {
  'use strict';
  const HISTORY_LIMIT = 20;
  const defaults = {
    first: ["Início","First"],
    previous: ["Anterior","Previous"],
    next: ["Próxima página de motivos","Next reason page"],
    download: ["Baixar página JSON","Download page JSON"],
    reopen: ["Reabrir relatório","Reopen report"],
    invalid: ["Página inválida.","Invalid page."],
    firstPageDownload: ["Baixar relatório JSON (página inicial)","Download report JSON (first page)"],
    firstPageHelp: ["Inclui a página inicial e os cursores de continuação.","Includes the first page and continuation cursors."],
    previousUnavailable: ["Use Início para voltar às primeiras páginas.","Use First to return to earlier pages."],
    page: ["Página {{page}} · {{count}} motivo(s). A navegação não altera os totais do diagnóstico.","Page {{page}} · {{count}} reason(s). Paging does not change diagnostic totals."],
    last: ["Última página.","Last page."],
    loading: ["Carregando página de motivos…","Loading reason page…"],
    error: ["Página {{page}} · {{message}}","Page {{page}} · {{message}}"],
    changed: ["Reabra o relatório para consultar a nova evidência.","Reopen the report to read the new evidence."],
    firstHelp: ["Voltar à página inicial já carregada, sem nova consulta.","Return to the loaded first page without another read."],
    previousHelp: ["Consultar a página anterior usando seu cursor salvo.","Read the previous page using its saved cursor."],
    nextHelp: ["Consultar apenas a próxima página de motivos.","Read only the next page of reasons."],
    downloadHelp: ["Baixar apenas a página carregada e seu cursor, sem consultar outras páginas.","Download only the loaded page and its cursor without reading other pages."],
    reopenHelp: ["Consultar novamente o relatório, sem solicitar restore.","Read the report again without requesting a restore."],
    errorwaveMissing: ["Onda não encontrada.","Wave not found."],
    errorattemptMissing: ["Tentativa de restore não encontrada nesta onda.","Restore attempt not found in this wave."],
    errorcursor: ["Cursor ou evidência de paginação inválida; reabra o relatório.","Invalid pagination cursor or evidence; reopen the report."],
    errorchangedAttempt: ["A evidência desta tentativa mudou; recarregue seus motivos antes de continuar.","The evidence for this attempt changed; reload its reasons before continuing."],
    errorchangedRead: ["A evidência mudou durante a leitura; recarregue seus motivos.","The evidence changed during the read; reload its reasons."],
    errorunavailable: ["Motivos persistidos indisponíveis; nenhum recálculo foi iniciado.","Persisted reasons are unavailable; no recalculation was started."],
    errortracking: ["Paginação Batch aguardando rastreamento íntegro das revisões.","Batch pagination is waiting for complete revision tracking."],
    errorrevision: ["Revisão da paginação Batch incompatível.","The Batch pagination revision is incompatible."],
    errorsignature: ["Assinatura da paginação indisponível.","The pagination signature is unavailable."],
  };
  function copy(key, values = {}) {
    const translated = window.t?.('restoreReasonPages.' + key, values);
    if (translated && translated !== 'restoreReasonPages.' + key) return translated;
    const template = defaults[key][window.raijinLocale?.() === 'en-US' ? 1 : 0];
    return template.replace(/{{(\w+)}}/g, (_, name) => String(values[name] ?? ''));
  }
  const errorKeys = new Map([
    ["Wave not found", "errorwaveMissing"],
    ["Restore attempt not found in this wave", "errorattemptMissing"],
    ["Cursor ou evidência de paginação inválida; reabra o relatório.", "errorcursor"],
    ["A evidência desta tentativa mudou; recarregue seus motivos antes de continuar.", "errorchangedAttempt"],
    ["A evidência mudou durante a leitura; recarregue seus motivos.", "errorchangedRead"],
    ["Motivos persistidos indisponíveis; nenhum recálculo foi iniciado.", "errorunavailable"],
    ["Paginação Batch aguardando rastreamento íntegro das revisões.", "errortracking"],
    ["Revisão da paginação Batch incompatível.", "errorrevision"],
    ["Assinatura da paginação indisponível.", "errorsignature"],
  ]);
  function invalidPage() { const error = Error(copy('invalid')); error.reasonPageKey = 'invalid'; return error; }
  const visible = (root, modal) => root.isConnected && !modal?.classList.contains('hidden');
  function reasonRows(items) {
    const fragment = document.createDocumentFragment();
    for (const reason of items) {
      if (!reason || typeof reason.code !== 'string' || typeof reason.message !== 'string' ||
        !Number.isFinite(reason.count) || !Array.isArray(reason.sample_keys) ||
        reason.sample_keys.length > 3 || reason.sample_keys.some(key => typeof key !== 'string')) {
        throw invalidPage();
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
    const state = {notice: null, current: first, history: [], busy: false, changed: false, controller: null, ticket: 0};
    function cancel() { state.ticket++; state.controller?.abort(); state.controller = null; state.busy = false; }
    const toolbar = document.createElement('div'); toolbar.className = 'row wave-report-reason-pages';
    const hint = document.createElement('p'); hint.className = 'hint wave-report-reason-page-status';
    hint.setAttribute('role', 'status');
    const labels = new Map();
    function button(key, action) {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary';
      labels.set(node, key); window.raijinExplicitLocale?.(node); node.textContent = copy(key); node.addEventListener('click', action); toolbar.append(node); return node;
    }
    const start = button('first', () => {
      if (state.busy) return; state.current = first; state.history = []; render();
    });
    const previous = button('previous', () => navigate('previous'));
    const next = button('next', () => navigate('next'));
    button('download', () => {
      const current = state.current;
      const blob = new Blob([JSON.stringify({wave_id: wave, attempt_id: attempt, page: current.number,
        items: current.items, next: current.next}, null, 2)], {type: 'application/json'});
      const url = URL.createObjectURL(blob), link = document.createElement('a');
      link.href = url; link.download = `wave-${wave}-attempt-${attempt}-reasons-page-${current.number}.json`;
      link.click(); setTimeout(() => URL.revokeObjectURL(url), 0);
    });
    const reload = button('reopen', async () => {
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
        if (root.isConnected) { state.notice = {error, reopen: true}; paintNotice(); }
      } finally {
        state.busy = false; if (root.isConnected) controls();
      }
    });
    root.append(hint, toolbar);
    const download = content.querySelector(`a[download="wave-${wave}-report.json"]`);
    if (download) download.dataset.waveReportExport = 'reason-first-page';
    function paintNotice() {
      const number = value => new Intl.NumberFormat(window.raijinLocale?.() || 'pt-BR').format(value);
      const notice = state.notice;
      const errorKey = notice?.error?.reasonPageKey || errorKeys.get(notice?.error?.message);
      const message = errorKey ? copy(errorKey) : String(notice?.error?.message ?? '');
      const value = notice?.loading ? copy('loading') : notice?.error ?
        (notice.reopen ? message : copy('error', {page:number(state.current.number), message})) +
          (state.changed ? ' ' + copy('changed') : '') :
        copy('page', {page:number(state.current.number), count:number(state.current.items.length)}) +
          (state.current.next ? '' : ' ' + copy('last'));
      if (hint.textContent !== value) hint.textContent = value;
    }
    function localize() {
      for (const [node,key] of labels) {
        if (node.textContent !== copy(key)) node.textContent = copy(key);
        const help = key === 'previous' && !state.history.length && state.current.number > 1 ?
          'previousUnavailable' : key + 'Help';
        window.RaijinButtonTooltips?.set(node, {title:copy(key),description:copy(help)});
      }
      if (download) {
        if (download.textContent !== copy('firstPageDownload')) download.textContent = copy('firstPageDownload');
        download.removeAttribute('title');
        download.dataset.popupText = copy('firstPageHelp');
        download.dataset.livePopup = '';
        download.setAttribute('aria-description', copy('firstPageHelp'));
        window.raijinExplicitLocale?.(download);
      }
      paintNotice();
    }
    function controls() {
      start.disabled = state.busy || state.changed || state.current.number === 1;
      previous.disabled = state.busy || state.changed || !state.history.length;
      next.disabled = state.busy || state.changed || !state.current.next;
      reload.disabled = state.busy;
      localize();
    }
    function render(rows = reasonRows(state.current.items)) {
      body.replaceChildren(rows);
      state.notice = null;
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
      const prior = state.notice;
      state.controller.signal.addEventListener('abort', () => { state.notice = prior; paintNotice(); }, {once: true});
      state.notice = {loading:true}; paintNotice();
      const done = window.RaijinPanelReads?.progress?.(hint, state.controller.signal) || (() => {});
      try {
        const query = new URLSearchParams({cursor: target.after, limit: String(limit)});
        const path = `/api/waves/${wave}/restore-attempts/${attempt}/reasons?${query}`;
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: state.controller.signal, managedRead: true, visible: isVisible})
          : await api(path, {signal: state.controller.signal, readTimeoutMs: 0});
        if (own !== state.ticket || !isVisible()) return;
        if (!Array.isArray(result.items) || result.items.length > limit ||
          (result.next !== null && typeof result.next !== 'string')) throw invalidPage();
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
        state.notice = {error}; paintNotice();
      } finally {
        done();
        if (own === state.ticket) {
          const aborted = state.controller?.signal.aborted;
          state.busy = false; state.controller = null;
          if (root.isConnected) { if (aborted) render(); else controls(); }
        }
      }
    }
    const localeController = new AbortController();
    document.addEventListener('raijin:language-changed', localize, {signal:localeController.signal});
    window.raijinI18nReady?.then(() => { if(root.isConnected) localize(); }, () => {});
    window.raijinExplicitLocale?.(hint);
    const observer = new MutationObserver(() => {
      if (!isVisible()) { cancel(); if (root.isConnected) controls(); }
      if (!root.isConnected) { observer.disconnect(); localeController.abort(); }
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
