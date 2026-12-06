/* One source-scoped response owns both the history and its actions. This
   reuses panel cancellation/error retention; it is NOT yet a persisted reader. */
(() => {
  const card = document.querySelector('#pipeline-history-card');
  const target = document.querySelector('#pipeline-history');
  if (!card || !target) return;
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''),
    String(selectedSource || ''), window.raijinLocale?.() || 'pt-BR']);
  let shownContext = null;
  const reader = RaijinPanelReads.create({
    path: () => `/api/sources/${encodeURIComponent(selectedSource)}/pipeline-history`,
    target: '#pipeline-history', contextKey: context,
    prepare: runs => {
      if (!Array.isArray(runs) || runs.some(run => !run || !Number.isSafeInteger(run.id) || run.id < 1)
          || new Set(runs.map(run => run.id)).size !== runs.length)
        throw new Error('Resposta de histórico incompatível.');
      return runs;
    },
    render: runs => {
      shownContext = context();
      card.classList.toggle('hidden', !runs.length);
      card.dataset.sourceId = String(selectedSource);
      target.innerHTML = runs.length ? `<p class="hint">Registro persistente da criação e administração do pipeline dinâmico desta origem. Cada execução preserva suas waves, parâmetros e linha do tempo mesmo após a migração ser concluída.</p><table><thead><tr><th>Execução</th><th>Status</th><th>Waves</th><th>Planejamento</th><th>Restore</th><th>Estratégia</th><th>Criada</th><th>Concluída</th><th></th></tr></thead><tbody>${runs.map(run => `<tr data-pipeline-run-id="${run.id}"><td>#${run.id} <small>${escape(run.planner_version)}</small>${run.recovered_from_run_id ? `<br><small data-pipeline-recovered-from>Recuperação da execução #${escape(run.recovered_from_run_id)}</small>` : ''}${run.successor_run_id ? `<br><small data-pipeline-successor>Reassimilada na execução #${escape(run.successor_run_id)}</small>` : ''}</td><td>${pipelineHistoryStatus(run.status)}${run.restore_validation_wave_id ? `<br><small>Validação isolada da wave #${escape(run.restore_validation_wave_id)}; demais restores retidos.</small>` : ''}</td><td>${fmt(run.completed_waves)} / ${fmt(run.waves)}</td><td>${bytes(run.target_max_bytes)} · limite automático ${duration(run.target_transfer_seconds)}${run.max_objects ? ` · máx. ${fmt(run.max_objects)} objetos` : ''}</td><td>${escape(run.restore_tier)} / ${duration(Number(run.restore_days || 0) * 86400)}${run.scheduled_restores ? ' · antecipado' : ''}</td><td>${run.transfer_strategy === 'AS_OBJECTS_AVAILABLE' ? 'Assim que disponível' : 'Após todos restaurados'}</td><td>${flightBoardDate(run.created_at)}</td><td>${flightBoardDate(run.completed_at)}</td><td><button class="secondary" type="button" data-pipeline-flight-board>Ver bordo</button></td></tr>`).join('')}</tbody></table>` : '';
      const rows = target.querySelectorAll('tbody tr');
      runs.forEach((run, index) => {
        const cell = rows[index].lastElementChild;
        cell.querySelector('[data-pipeline-flight-board]').onclick = () => showPipelineHistoryFlightBoard(run.id);
        if (!run.restore_validation_wave_id
            && (run.planner_version !== 'v5-import-list' || ['COMPLETED', 'HISTORICAL'].includes(run.status))) return;
        const button = document.createElement('button');
        button.type = 'button'; button.className = 'secondary'; button.dataset.requiredRole = 'OPERATOR';
        if (run.restore_validation_wave_id) {
          button.textContent = 'Liberar próximas waves';
          button.disabled = !run.restore_validation_can_release;
          button.dataset.pipelineValidationRunId = String(run.id);
          button.dataset.help = run.restore_validation_can_release
            ? 'Após revisar o relatório da wave de validação, permitir novos restores AWS.'
            : 'Aguarde a evidência por objeto de que a AWS aceitou todos os pedidos de restore da wave.';
          button.onclick = () => releasePipelineRestoreValidation(run.id, run.restore_validation_wave_id);
        } else {
          button.textContent = 'Reassimilar pipeline';
          button.dataset.pipelineRecoveryRunId = String(run.id);
          button.onclick = () => recoverImportPipeline(run.id);
        }
        cell.prepend(button);
      });
    },
  });
  function changed() {
    reader.scopeChanged();
    if (shownContext !== context()) {
      shownContext = null; card.classList.add('hidden');
      delete card.dataset.sourceId; target.textContent = '';
    }
  }
  for (const name of ['raijin:source-changed', 'raijin:project-changed'])
    document.addEventListener(name, changed);
  window.raijinRefreshPipelineHistory = options => {
    changed();
    if (!selectedSource) { reader.reset(); card.classList.add('hidden'); return Promise.resolve(false); }
    // Show preparation/failure on the first read, but never blank a confirmed
    // table during refresh. Empty successful responses alone hide the card.
    if (shownContext !== context()) {
      card.classList.remove('hidden'); target.textContent = 'Carregando histórico do pipeline…';
    }
    return reader.load(options);
  };
})();
