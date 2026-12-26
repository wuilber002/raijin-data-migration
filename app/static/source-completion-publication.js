/* Explicit source report reads, dated in-flow notices and bounded text pages. */
(() => {
  'use strict';
  let active = null, opened = null, observer = null;
  const t = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const modal = () => document.querySelector('#source-completion-modal');
  const content = () => document.querySelector('#source-completion-content');
  const selected = () => typeof selectedSource === 'undefined' ? active?.source : String(selectedSource || '');
  const dateLabel = value => Number.isFinite(Date.parse(value)) ? new Date(value).toLocaleString(window.raijinLocale?.() || 'pt-BR') : String(value);
  function cancel() { active?.controller.abort(); active = null; opened = null; }
  function begin(source, {preserve = false} = {}) {
    const previous = active;
    previous?.controller.abort();
    if (!preserve || opened?.source !== String(source)) opened = null;
    active = {source: String(source), controller: new AbortController(), loadingReport: true};
    if (!observer && modal()) {
      observer = new MutationObserver(() => { if (modal()?.classList.contains('hidden')) cancel(); });
      observer.observe(modal(), {attributes: true, attributeFilter: ['class']});
    }
    return active;
  }
  function current(request) {
    return Boolean(request) && request === active && !request.controller.signal.aborted && selected() === request.source &&
      !modal()?.classList.contains('hidden');
  }
  async function read(request, path, target, managedRead = true) {
    const signal = request.controller.signal;
    const done = window.RaijinPanelReads.progress(target, signal);
    try {
      return await window.RaijinPanelReads.fetchLong(path, {
        signal, managedRead, visible: () => current(request), visibilityTarget: modal(),
      });
    } finally { done(); }
  }
  function failed(request, error) {
    if (!current(request)) return;
    request.loadingReport = false;
    if (opened?.note.isConnected) opened.setNotice('failed',error.message);
  }
  function attach(data, request) {
    if (!current(request)) return;
    request.loadingReport = false;
    const point = data?.completion_publication, health = data?.read_model;
    if (point?.protocol !== 1 || String(point.source_id) !== request.source || !health ||
        !['AVAILABLE', 'STALE'].includes(health.availability)) return;
    const target = content(); if (!target) return;
    target.querySelector('.source-completion-publication-note')?.remove();
    const note = document.createElement('aside'); note.className = 'source-completion-publication-note'; note.setAttribute('role', 'status');
    Object.assign(note.style, {position: 'static', padding: '.75rem', marginBottom: '1rem', border: '1px solid #52627e',
      borderRadius: '6px', overflowWrap: 'anywhere'});
    const title = document.createElement('strong');
    const date = document.createElement('span'); date.className = 'hint';
    date.dataset.popupText = `${point.sampled_at} · ${point.computed_at}`;date.tabIndex=0;
    note.append(title, date);
    let warning=null;
    if (health.availability === 'STALE' || health.reason_codes?.includes('PANEL_BUILD_ERROR') ||
        !Number.isFinite(Date.parse(point.computed_at))) {
      warning = document.createElement('p'); warning.className = 'warning';
      warning.dataset.popupText = (Array.isArray(health.reason_codes) ? health.reason_codes : []).filter(v => typeof v === 'string').slice(0, 20).join(', ');
      if(warning.dataset.popupText)warning.tabIndex=0;
      note.append(warning);
    }
    const status = document.createElement('p'); status.className = 'hint';
    const refresh = document.createElement('button'); refresh.type = 'button'; refresh.className = 'secondary';
    let noticeKey=null, detail='';
    const notices={
      failed:['Não foi possível atualizar; versão aberta preservada.','Could not refresh; opened version retained.'],
      uncertain:['A publicação pode ter mudado desde a última leitura. Atualize para conferir; a versão aberta foi preservada.',
        'The publication may have changed since the last read. Refresh to check; the opened version was retained.'],
      newer:['Há uma publicação mais nova. Atualize para lê-la; a versão aberta foi preservada.',
        'A newer publication is available. Refresh to read it; the opened version was retained.'],
    };
    const localize=()=>{
      title.textContent=t('Relatório persistido da source','Persisted source report');
      const details=`${t('Dados observados em','Data observed at')}: ${dateLabel(point.sampled_at)} · `+
        `${t('Consolidado em','Consolidated at')}: ${dateLabel(point.computed_at)} · ${t('Versão','Version')}: ${health.version}. `+
        t('Abrir esta tela não recalcula o relatório.','Opening this screen does not recalculate the report.');
      title.hidden=!warning;
      if(title.hidden)RaijinFreshness.present(date,true,title.textContent+' · '+details);
      else date.textContent=' '+details;
      if(warning)warning.textContent=t('Desatualizado — último resultado preservado; não representa necessariamente o estado atual.',
        'Stale — last result retained; it may not reflect the current state.');
      refresh.textContent=t('Atualizar relatório','Refresh report');
      status.textContent=noticeKey?[t(...notices[noticeKey]),detail].filter(Boolean).join(' '):'';
    };
    function setNotice(key,raw=''){noticeKey=key;detail=raw;localize();}
    localize();
    refresh.onclick = async () => {
      if (refresh.disabled || !note.isConnected) return;
      const details = [...target.querySelectorAll('details')].map((element, index) => element.open ? index : -1).filter(i => i >= 0);
      refresh.disabled = true;
      try {
        const result = await window.showSourceCompletion({background: true});
        if (result) [...target.querySelectorAll('details')].forEach((element, index) => { element.open = details.includes(index); });
      } finally { refresh.disabled = false; }
    };
    note.append(status, refresh); target.prepend(note);
    opened = {source: request.source, generation: health.generation, version: health.version, point: point.generation, note, localize, setNotice,
      throughput: data.throughput || null};
    attachTexts(data, target, opened);
    if (request.resync) display(request.resync);
    if (request.reportNotice) display(request.reportNotice);
    request.reportNotice = request.resync = null;
  }
  function attachTexts(data, target, parent) {
    target.querySelector('.source-completion-texts')?.remove();
    const points = (data.autoscaling?.curve || []).filter(point => point.text_pages);
    if (!points.length) return;
    const section = document.createElement('details'); section.className = 'source-completion-details source-completion-texts';
    const summary = document.createElement('summary'); summary.textContent = t('Textos históricos das decisões', 'Historical decision texts');
    const hint = document.createElement('p'); hint.className = 'hint'; hint.textContent = t(
      'JSON integral em partes. Cada clique lê somente a parte escolhida; nenhum trecho foi descartado.',
      'Complete JSON in parts. Each click reads only the selected part; no text has been discarded.');
    section.append(summary, hint);
    points.slice(0, 121).forEach((point, index) => {
      const access = point.text_pages, row = document.createElement('details');
      const label = document.createElement('summary'); label.textContent = `${t('Decisão', 'Decision')} ${index + 1} · ${point.at}`;
      const state = document.createElement('p'); state.className = 'hint';
      const output = document.createElement('pre'); output.style.whiteSpace = 'pre-wrap'; output.style.overflowWrap = 'anywhere';
      Object.assign(output.style, {maxHeight: '16rem', overflow: 'auto', maxWidth: '100%'});
      const previous = document.createElement('button'), next = document.createElement('button'), load = document.createElement('button');
      for (const button of [load, previous, next]) { button.type = 'button'; button.className = 'secondary'; }
      load.textContent = t('Ler primeira parte', 'Read first part'); previous.textContent = t('Anterior', 'Previous'); next.textContent = t('Próxima', 'Next');
      previous.disabled = true; next.disabled = true;
      let ordinal = -1, serial = 0;
      async function readPart(part) {
        const request = active, run = ++serial;
        if (!request || opened !== parent || !current(request)) return;
        load.disabled = previous.disabled = next.disabled = true;
        state.textContent = t('Lendo parte persistida…', 'Reading persisted part…');
        try {
          const result = await read(request,
            `/api/sources/${parent.source}/completion-statistics/text?token=${encodeURIComponent(access.token)}&part=${part}`, state, false);
          if (!current(request) || opened !== parent || !section.isConnected || run !== serial) return;
          if (result.generation !== parent.point || result.part !== part || result.parts !== access.parts ||
              typeof result.body !== 'string' || result.body.length > 8192) throw new Error(t('Parte incompatível; reabra o relatório.', 'Changed part; reopen the report.'));
          ordinal = part; output.textContent = result.body;
          state.textContent = `${t('Parte', 'Part')} ${part + 1} / ${result.parts}`;
        } catch (error) {
          if (current(request) && opened === parent && run === serial && error.name !== 'AbortError') state.textContent = error.message;
        } finally {
          if (current(request) && opened === parent && run === serial) {
            load.disabled = false; previous.disabled = ordinal <= 0; next.disabled = ordinal < 0 || ordinal + 1 >= access.parts;
          }
        }
      }
      load.onclick = () => readPart(0); previous.onclick = () => readPart(ordinal - 1); next.onclick = () => readPart(ordinal + 1);
      row.append(label, load, previous, next, state, output); section.append(row);
    });
    target.append(section);
  }
  function publication(change) {
    // Only hints that race a read need replay after the DOM is replaced.
    if (current(active)) {
      if (change.kind === 'RESYNC') {
        if (active.loadingReport) active.resync = change;
        if (active.loadingSeries) active.seriesResync = change;
      }
      else if (change.kind === 'CONSOLE_PROJECTION_PUBLISHED' && String(change.source_id) === active.source &&
          ['source-completion','source-throughput'].includes(change.family)) {
        const key = change.family === 'source-throughput' ? 'seriesNotice' : 'reportNotice';
        const prior = active[key];
        const loading = key === 'seriesNotice' ? active.loadingSeries : active.loadingReport;
        if (loading && (!prior || prior.generation !== change.generation || Number(change.version) > Number(prior.version)))
          active[key] = change;
      }
    }
    display(change);
  }
  function seriesAttached(source) {
    const request = context(source);
    if (!request) return;
    request.loadingSeries = false;
    if (request.seriesNotice) display(request.seriesNotice, true);
    if (request.seriesResync) display(request.seriesResync, true);
    request.seriesNotice = request.seriesResync = null;
  }
  function display(change, seriesOnly = false) {
    const series=content()?.querySelector('.source-throughput-publication-note');
    const uncertainResync=change.kind==='RESYNC' && typeof change.generation!=='string';
    if(series && !modal()?.classList.contains('hidden') &&
        (uncertainResync || change.kind==='RESYNC' && typeof change.generation==='string' && change.generation!==series.dataset.generation ||
         change.kind==='CONSOLE_PROJECTION_PUBLISHED' && change.family==='source-throughput' &&
          String(change.source_id)===series.dataset.sourceId &&
          (change.generation!==series.dataset.generation || Number(change.version)>Number(series.dataset.version)))) {
      if(!series.querySelector('.source-throughput-newer')){
        const note=document.createElement('p');note.className='source-throughput-newer warning';
        note.textContent=uncertainResync
          ? t('A série pode ter mudado desde a última leitura. Atualize o gráfico para conferir; a versão aberta foi preservada.',
            'The series may have changed since the last read. Refresh the chart to check; the opened version was retained.')
          : t('Há uma série mais nova. Atualize o gráfico para lê-la; a versão aberta foi preservada.',
            'A newer series is available. Refresh the chart to read it; the opened version was retained.');series.append(note);
      }
    }
    if (seriesOnly || !opened?.note.isConnected || modal()?.classList.contains('hidden')) return;
    const generationChanged = typeof change.generation === 'string' && change.generation !== opened.generation;
    if (change.kind === 'RESYNC') {
      if (typeof change.generation !== 'string') {
        opened.setNotice('uncertain');
        return;
      }
      if (!generationChanged) return;
    }
    else if (change.kind !== 'CONSOLE_PROJECTION_PUBLISHED' || change.family !== 'source-completion' ||
        String(change.source_id) !== opened.source || !generationChanged && Number(change.version) <= opened.version) return;
    opened.setNotice('newer');
  }
  document.addEventListener('raijin:language-changed',()=>{if(opened?.note.isConnected)opened.localize();});
  document.addEventListener('raijin:source-changed', event => {
    if (active && String(event.detail?.sourceId || '') !== active.source) { cancel(); window.closeSourceCompletionModal?.(); }
  });
  document.addEventListener('raijin:project-changed', () => { if (active) { cancel(); window.closeSourceCompletionModal?.(); } });
  const context = source => active && active.source === String(source) && current(active) ? active : null;
  const throughput = source => context(source) && opened?.source === String(source) ? opened.throughput : null;
  window.RaijinSourceCompletionPublication = {begin, current, context, cancel, attach, failed, publication, throughput, read, seriesAttached};
})();
