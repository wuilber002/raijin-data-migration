/* Keep the explicitly opened publication; newer versions only offer a reread. */
(() => {
  'use strict';
  let opened = null, pending = false, reading = null;
  const t = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  function attach(data) {
    const point = data?.report_publication, health = data?.read_model;
    if (point?.protocol !== 1 || point.wave_id !== data.wave_id || !['CURRENT', 'SAVED'].includes(point.kind) ||
        !Number.isSafeInteger(point.source_version) || point.source_version < 1 ||
        typeof point.sampled_at !== 'string' || !Number.isFinite(Date.parse(point.sampled_at)) || !health ||
        !['AVAILABLE', 'STALE'].includes(health.availability)) return;
    const content = document.querySelector('#wave-report-content');
    if (!content || content.querySelector('.wave-report-publication-note')) return;
    const note = document.createElement('aside'); note.className = 'wave-report-publication-note'; note.setAttribute('role', 'status');
    note.style.padding = '.75rem'; note.style.marginBottom = '1rem'; note.style.border = '1px solid #52627e';
    note.style.borderRadius = '6px'; note.style.overflowWrap = 'anywhere';
    const title = document.createElement('strong');
    const date = document.createElement('span'); date.className = 'hint';
    note.append(title, date);
    let stale=null;
    if (health.availability === 'STALE' || health.reason_codes?.includes('PANEL_BUILD_ERROR')) {
      stale = document.createElement('p'); stale.className = 'warning';
      const reasons = Array.isArray(health.reason_codes) ? health.reason_codes.filter(value => typeof value === 'string').slice(0, 20) : [];
      if (reasons.length) {stale.dataset.popupText = reasons.join(', ');stale.tabIndex=0;}
      note.append(stale);
    }
    const status = document.createElement('p'); status.className = 'hint';
    status.style.marginBottom = '.5rem';
    const refresh = document.createElement('button'); refresh.type = 'button'; refresh.className = 'secondary';
    let state=null;
    const notices={
      reading:['Lendo a publicação disponível…','Reading the available publication…'],
      retained:['Não foi possível atualizar; versão aberta preservada.','Could not refresh; opened version retained.'],
      uncertain:['A publicação pode ter mudado desde a última leitura. Atualize para conferir; a versão aberta foi preservada.',
        'The publication may have changed since the last read. Refresh to check; the opened version was retained.'],
      newer:['Há uma publicação mais nova. Atualize para lê-la; a versão aberta foi preservada.',
        'A newer publication is available. Refresh to read it; the opened version was retained.']
    };
    function localize(){
      title.textContent=point.kind==='SAVED'?t('Relatório histórico preservado','Preserved historical report'):
        t('Relatório persistido da wave','Persisted wave report');
      const details=`${t('Consolidado em','Consolidated at')}: ${new Date(point.sampled_at).toLocaleString(window.raijinLocale?.()||'pt-BR')} · `+
        `${t('Versão de origem','Source version')}: ${point.source_version}.`;
      const context=point.kind==='SAVED'?t('Evidência preservada; não representa o processamento atual.','Preserved evidence; not current processing.'):
        t('Dados do mesmo ponto; abrir a tela não os recalcula.','Data from one point; opening the screen does not recalculate it.');
      title.hidden=!stale && point.kind==='CURRENT';
      if(stale) date.textContent=' '+details+' '+context;
      else {
        RaijinFreshness.present(date,true,title.textContent+' · '+details+(title.hidden?' '+context:''));
        if(!title.hidden) title.append(' — '+context);
      }
      date.dataset.sampledAt=point.sampled_at;
      if(stale)stale.textContent=t('Desatualizado — exibindo a última publicação válida.','Stale — showing the last valid publication.');
      refresh.textContent=t('Atualizar relatório','Refresh report');
      status.textContent=state?t(...notices[state]):'';
    }
    function setNotice(value){state=value;localize();}
    localize();
    refresh.onclick = async () => {
      if (pending || !note.isConnected) return;
      pending = true; refresh.disabled = true;
      setNotice('reading');
      try {
        const result = await window.report(data.wave_id);
        if (!result && note.isConnected) setNotice('retained');
      } catch (_error) {
        if (note.isConnected) setNotice('retained');
      } finally { pending = false; refresh.disabled = false; }
    };
    note.append(status, refresh); content.prepend(note);
    opened = {wave: data.wave_id, generation: health.generation, version: health.version, note, localize, setNotice};
  }
  document.addEventListener('raijin:language-changed',()=>{if(opened?.note.isConnected)opened.localize();});
  function publication(change) {
    if (reading && !reading.controller?.signal.aborted) {
      if (change.kind === 'RESYNC') reading.resync = change;
      else if (change.kind === 'CONSOLE_PROJECTION_PUBLISHED' && change.family === 'wave-report' &&
          Number(change.wave_id) === reading.wave && (!reading.notice || reading.notice.generation !== change.generation ||
          Number(change.version) > Number(reading.notice.version))) reading.notice = change;
    }
    display(change);
  }
  function display(change) {
    if (!opened?.note.isConnected) return;
    const modal = document.querySelector('#wave-report-modal');
    if (modal?.classList.contains('hidden')) return;
    const generationChanged = typeof change.generation === 'string' && typeof opened.generation === 'string' &&
      change.generation !== opened.generation;
    if (change.kind === 'RESYNC') {
      if (typeof change.generation !== 'string') {
        opened.setNotice('uncertain');
        return;
      }
      if (!generationChanged) return;
    } else if (change.kind !== 'CONSOLE_PROJECTION_PUBLISHED' || change.family !== 'wave-report' ||
        Number(change.wave_id) !== opened.wave || (!generationChanged && Number(change.version) <= opened.version)) return;
    opened.setNotice('newer');
  }
  window.RaijinWaveReportPublication = {attach, publication};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) {
    const result = original(...args);
    const controller = window.raijinWaveReportRead?.controller;
    // The underlying reader ignores duplicate opens of the same active wave.
    if (controller && reading?.controller === controller) return result;
    const request = reading = {wave:Number(args[0]), controller};
    try {
      const data = await result;
      if (data && reading === request && !controller?.signal.aborted) {
        attach(data);
        if (request.resync) display(request.resync);
        if (request.notice) display(request.notice);
      }
      return data;
    } finally {
      if (reading === request) reading = null;
    }
  };
})();
