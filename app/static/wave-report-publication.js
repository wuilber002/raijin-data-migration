/* A static provenance notice; opening it never schedules or recalculates. */
(() => {
  'use strict';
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
    title.textContent = point.kind === 'SAVED' ? t('Relatório histórico preservado', 'Preserved historical report') :
      t('Relatório persistido da wave', 'Persisted wave report');
    const date = document.createElement('p'); date.className = 'hint'; date.style.marginBottom = '0';
    date.textContent = `${t('Consolidado em', 'Consolidated at')}: ${point.sampled_at} · ` +
      `${t('Versão de origem', 'Source version')}: ${point.source_version}. ` +
      (point.kind === 'SAVED' ? t('Evidência preservada; não representa o processamento atual.', 'Preserved evidence; not current processing.') :
        t('Dados do mesmo ponto; abrir a tela não os recalcula.', 'Data from one point; opening the screen does not recalculate it.'));
    note.append(title, date);
    if (health.availability === 'STALE') {
      const stale = document.createElement('p'); stale.className = 'warning';
      stale.textContent = t('Desatualizado — exibindo a última publicação válida.', 'Stale — showing the last valid publication.');
      const reasons = Array.isArray(health.reason_codes) ? health.reason_codes.filter(value => typeof value === 'string').slice(0, 20) : [];
      if (reasons.length) stale.title = reasons.join(', ');
      note.append(stale);
    }
    content.prepend(note);
  }
  window.RaijinWaveReportPublication = {attach};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) {
    const data = await original(...args); if (data) attach(data); return data;
  };
})();
