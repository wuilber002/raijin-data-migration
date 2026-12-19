/* Discovery has its own context/focus, retry budget and DOM fingerprint. */
(() => {
  const context = () => JSON.stringify([window.raijinLocale?.() || 'pt-BR', focusedDiscoveryJobId]);
  let scrolled = null;
  const reader = RaijinPanelReads.create({
    path: () => '/api/discovery-queue'+(focusedDiscoveryJobId ? `?focus_job_id=${encodeURIComponent(focusedDiscoveryJobId)}` : ''),
    target: '#discovery-queue', contextKey: context,
    asyncPreparation: true, managedRead: true, globalRead: true, priority: 1,
    visible: () => Boolean(document.querySelector('#view-queue.active')),
    prepare: rows => {
      const valid = Array.isArray(rows) && rows.length <= 5 && rows.every(job => job && typeof job === 'object'
        && !Array.isArray(job) && Number.isSafeInteger(job.id) && job.id > 0
        && Number.isSafeInteger(job.source_id) && job.source_id > 0);
      if (!valid) throw new TypeError(window.raijinLocale?.() === 'en-US'
        ? 'Incomplete discovery queue response.' : 'Resposta da fila de discovery incompleta.');
      return {rows: rows.slice(0, 5), focus: focusedDiscoveryJobId, context: context()};
    },
    render: ({rows, focus}) => {
      const found = rows.some(job => Number(job.id) === focus);
      const header = focus ? `<p class="hint">Pesquisa #${focus} · <button type="button" class="secondary" data-clear-discovery-focus>Ver fila atual</button></p>` : '';
      const missing = focus && !found ? `<p class="warning" role="status">O job #${focus} não foi encontrado na fila de discovery. Se a tentativa ocorreu antes da correção, ela pode não ter sido gravada; inicie uma nova pesquisa e acompanhe o link exibido no relatório.</p>` : '';
      document.querySelector('#discovery-queue').innerHTML = header+missing+(rows.length ? `<div class="discovery-queue-table-wrap"><table class="discovery-queue-table"><thead><tr><th>Última execução</th><th>Origem</th><th>Método</th><th>Estado atual</th><th>Checkpoint</th><th>Tempo ativo</th><th>Tentativas</th><th>Mensagens</th><th>Ação</th></tr></thead><tbody>${rows.map(job => `<tr id="discovery-job-${job.id}"><td>#${job.id}</td><td><span class="discovery-origin" title="${escape(job.source_name)} (#${job.source_id})">${escape(job.source_name)}</span></td><td><span class="discovery-method">${discoveryModeLabel(job.mode)}</span></td><td><b>${escape(job.state)}</b></td><td class="discovery-checkpoint">${discoveryCheckpoint(job)}</td><td>${duration(job.elapsed_seconds)}</td><td>${job.attempts}</td><td>${discoveryMessages(job)}</td><td>${['READY', 'RUNNING'].includes(job.state) ? `<button type="button" class="warn discovery-cancel" data-cancel-discovery-job="${job.id}" title="Interromper este job. Checkpoints confirmados serão preservados; uma chamada AWS em andamento pode terminar antes da parada.">Interromper</button>` : '—'}</td></tr>`).join('')}</tbody></table></div>` : 'Nenhum discovery remoto na fila.');
      for (const row of document.querySelectorAll('#discovery-queue tr[id]'))
        [...row.querySelectorAll('details')].forEach((detail,index) => { detail.id = `${row.id}-detail-${index}`; });
    },
    after: data => {
      discoveryQueueRows = data.rows;
      if (!data.focus || scrolled === data.context || !data.rows.some(job => Number(job.id) === data.focus)) return;
      scrolled = data.context;
      requestAnimationFrame(() => {
        if (context() === data.context && document.querySelector('#view-queue.active'))
          document.getElementById(`discovery-job-${data.focus}`)?.scrollIntoView({behavior: 'smooth', block: 'center'});
      });
    },
  });
  window.raijinRefreshDiscoveryQueuePanel = options => reader.load(options);
})();
