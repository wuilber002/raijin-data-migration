/* Explicit, bounded history/text reads. Opening a report starts no detail jobs. */
(() => {
  'use strict';
  const t = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const names = {tasks: t('Tarefas', 'Tasks'), restore_attempts: t('Tentativas de restore', 'Restore attempts'),
    transfer_lane_segments: t('Intervalos da transferência', 'Transfer intervals'), transfer_dispatch_batches: t('Lotes de despacho', 'Dispatch batches'),
    waves: t('Texto da wave', 'Wave text')};
  const columns = {
    tasks: ['id', 'kind', 'state', 'attempts', 'error'],
    restore_attempts: ['id', 'job_id', 'aws_region', 'job_status', 'expected_objects', 'succeeded_objects',
      'failed_objects', 'manifest_key', 'report_manifest_key', 'batch_describe_requests',
      'completion_report_list_requests', 'completion_report_get_requests', 'failure_summary', 'created_at', 'completed_at'],
    transfer_lane_segments: ['id', 'worker_slot', 'started_at', 'completed_at', 'bytes_transferred',
      'object_count', 'entry_reason', 'exit_reason', 'nearest_expiry_at'],
    transfer_dispatch_batches: ['id', 'state', 'priority_band', 'priority_score', 'object_limit', 'byte_limit',
      'object_count', 'bytes_planned', 'worker_target', 'reason', 'preempted_batch_id', 'started_at', 'completed_at'],
    waves: ['id', 'restore_reapproval_reason']};
  const labels = {id: 'ID', kind: t('Tipo', 'Kind'), state: t('Estado', 'State'), attempts: t('Tentativas', 'Attempts'),
    error: t('Erro', 'Error'), job_id: 'Batch job', aws_region: t('Região', 'Region'), job_status: t('Estado Batch', 'Batch state'),
    expected_objects: t('Objetos esperados', 'Expected objects'), succeeded_objects: t('Aceitos', 'Accepted'), failed_objects: t('Falhas', 'Failed'),
    manifest_key: t('Manifesto', 'Manifest'), report_manifest_key: t('Relatório Batch', 'Batch report'),
    batch_describe_requests: 'DescribeJob', completion_report_list_requests: 'ListObjectsV2', completion_report_get_requests: 'GetObject',
    failure_summary: t('Resumo da falha', 'Failure summary'), created_at: t('Criado em', 'Created'), completed_at: t('Concluído em', 'Completed'),
    worker_slot: 'Raiju', started_at: t('Início', 'Started'), bytes_transferred: t('Bytes transferidos', 'Transferred bytes'),
    object_count: t('Objetos', 'Objects'), entry_reason: t('Motivo de entrada', 'Entry reason'), exit_reason: t('Motivo de saída', 'Exit reason'),
    nearest_expiry_at: t('Expiração mais próxima', 'Nearest expiry'), priority_band: t('Faixa', 'Band'), priority_score: t('Prioridade', 'Priority'),
    object_limit: t('Limite de objetos', 'Object limit'), byte_limit: t('Limite em bytes', 'Byte limit'), bytes_planned: t('Bytes planejados', 'Planned bytes'),
    worker_target: t('Meta de Raijus', 'Target Raijus'), reason: t('Motivo', 'Reason'), preempted_batch_id: t('Lote anterior', 'Previous batch'),
    restore_reapproval_reason: t('Motivo de reaprovação do restore', 'Restore reapproval reason')};
  function attach(data) {
    if (!data?.history_pages || !Number.isSafeInteger(data.wave_id)) return;
    const content = document.querySelector('#wave-report-content'), modal = document.querySelector('#wave-report-modal');
    if (!content || content.querySelector('.wave-report-history-pages')) return;
    const wave = data.wave_id, states = {};
    const originals = {tasks: [...(data.tasks || [])].reverse(),
      restore_attempts: (data.restore_attempts || []).map(item => ({id: item.id, job_id: item.job_id,
        aws_region: item.region, job_status: item.status, expected_objects: item.expected,
        succeeded_objects: item.succeeded, failed_objects: item.failed, manifest_key: item.manifest_key,
        report_manifest_key: item.report_manifest_key, failure_summary: item.failure_summary,
        created_at: item.created_at, completed_at: item.completed_at,
        batch_describe_requests: item.request_metrics?.describe_requests,
        completion_report_list_requests: item.request_metrics?.completion_report_list_requests,
        completion_report_get_requests: item.request_metrics?.completion_report_get_requests})),
      transfer_lane_segments: [...(data.continuous_lane?.segments || [])].reverse(),
      transfer_dispatch_batches: [...(data.continuous_lane?.dispatch_batches || [])].reverse(),
      waves: [{id: data.wave_id, restore_reapproval_reason: data.restore_reapproval?.reason}]};
    for (const kind of Object.keys(names)) {
      const info = data.history_pages[kind], items = originals[kind];
      if (!info || !Number.isInteger(info.limit) || info.limit < 1 || info.limit > 100 || items.length > info.limit) continue;
      if (kind === 'waves' && (info.next !== null || info.limit !== 1)) continue;
      const first = {items: items.map(item => ({...item, report_text_lengths: info.text_previews?.[item.id] || {}})),
        after: null, next: info.next, number: 1};
      states[kind] = {first, current: first, history: [], changed: false, limit: info.limit, previews: info.text_previews || {}};
    }
    let selected = Object.keys(states).find(kind => states[kind].current.next || Object.keys(states[kind].previews).length);
    if (!selected) return;
    const root = document.createElement('details'); root.className = 'wave-report-history-pages';
    root.style.marginTop = '1rem';
    const initialDownload = content.querySelector(`a[download="wave-${wave}-report.json"]`);
    if (initialDownload) {
      initialDownload.textContent = t('Baixar relatório JSON (páginas iniciais)', 'Download report JSON (initial pages)');
      initialDownload.title = t('Inclui os totais e as páginas iniciais. Consulte as continuações nos históricos.',
        'Includes totals and initial pages. Use the history controls for subsequent pages.');
    }
    const heading = document.createElement('summary'); heading.textContent = t('Históricos paginados e textos completos', 'Paged histories and full text'); root.append(heading);
    const note = document.createElement('p'); note.className = 'hint';
    note.textContent = t('Metadados mais recentes primeiro. Navegar não altera os totais do relatório. A tabela tem rolagem horizontal; textos excedentes são consultados separadamente.',
      'Newest metadata first. Paging does not change report totals. The table scrolls horizontally; additional text is read separately.');
    root.append(note);
    const tabs = document.createElement('div'); tabs.className = 'row'; root.append(tabs);
    const controls = document.createElement('div'); controls.className = 'row'; controls.style.marginTop = '.4rem'; root.append(controls);
    const status = document.createElement('p'); status.setAttribute('role', 'status'); root.append(status);
    const viewport = document.createElement('div'); viewport.className = 'wave-report-history-viewport'; viewport.style.overflowX = 'auto'; root.append(viewport);
    viewport.tabIndex = 0; viewport.setAttribute('aria-label', t('Tabela de histórico com rolagem horizontal', 'Horizontally scrollable history table'));
    const extras = document.createElement('div'); extras.style.marginTop = '.5rem'; root.append(extras);
    const textBox = document.createElement('section'); textBox.className = 'wave-report-text-chunk'; root.append(textBox);
    let busy = false, controller = null, ticket = 0, textState = null, reasonNavigation = null, previousStatus = null;
    const alive = () => root.isConnected && !modal?.classList.contains('hidden') && root.open;
    const button = (parent, label, action) => {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary';
      node.style.maxWidth = '100%'; node.style.whiteSpace = 'normal'; node.style.overflowWrap = 'anywhere';
      node.textContent = label; node.addEventListener('click', action); parent.append(node); return node;
    };
    function cancel() { ticket++; controller?.abort(); controller = null; busy = false; reasonNavigation?.cancel();
      if (previousStatus !== null) { status.textContent = previousStatus; previousStatus = null; } }
    for (const kind of Object.keys(states)) button(tabs, names[kind], () => {
      cancel(); selected = kind; textState = null; textBox.replaceChildren(); render();
    });
    const first = button(controls, t('Página inicial', 'First page'), () => {
      if (busy) return; const state = states[selected]; state.current = state.first; state.history = []; render();
    });
    const previous = button(controls, t('Página anterior', 'Previous page'), () => navigate('previous'));
    const next = button(controls, t('Próxima página', 'Next page'), () => navigate('next'));
    button(controls, t('Baixar metadados desta página', 'Download this metadata page'), () => {
      const current = states[selected].current;
      const blob = new Blob([JSON.stringify({wave_id: wave, collection: selected, page: current.number,
        items: current.items, next: current.next}, null, 2)], {type: 'application/json'});
      const url = URL.createObjectURL(blob), link = document.createElement('a');
      link.href = url; link.download = `wave-${wave}-${selected}-page-${current.number}.json`;
      link.click(); setTimeout(() => URL.revokeObjectURL(url), 0);
    });
    const reopen = button(controls, t('Reabrir relatório', 'Reopen report'), async () => {
      if (busy || typeof report !== 'function') return;
      busy = true; update();
      try { await report(wave); } catch (error) { status.textContent = error.message; }
      finally { busy = false; if (root.isConnected) update(); }
    });
    function update() {
      const state = states[selected];
      first.disabled = busy || state.changed || state.current.number === 1;
      previous.disabled = busy || state.changed || !state.history.length;
      next.disabled = busy || state.changed || !state.current.next;
      reopen.disabled = busy;
      for (const child of textBox.querySelectorAll(':scope > button')) child.disabled = busy;
    }
    function textButton(parent, kind, id, field) {
      if (!columns[kind]?.includes(field) || !Number.isSafeInteger(id) || id < 1) return;
      button(parent, `${t('Texto completo', 'Full text')}: #${id} · ${field}`, () => {
        if (busy || !alive()) return;
        loadText(0, 'first', {kind, id, field, offset: 0, history: [], next: null});
      });
    }
    function render() {
      reasonNavigation?.cancel(); reasonNavigation = null;
      textState = null; textBox.replaceChildren();
      const state = states[selected], current = state.current;
      status.textContent = `${names[selected]} · ${t('Página', 'Page')} ${current.number} · ${current.items.length} ${t('registro(s).', 'record(s).')}` +
        (current.next ? '' : t(' Última página.', ' Last page.'));
      const table = document.createElement('table'), head = table.createTHead().insertRow(), body = table.createTBody();
      table.style.minWidth = selected === 'waves' ? '0' : selected === 'tasks' ? '720px' : '1100px';
      if (selected === 'waves') { table.style.display = 'table'; table.style.width = '100%'; table.style.tableLayout = 'fixed'; }
      for (const field of columns[selected]) {
        const cell = document.createElement('th'); cell.textContent = labels[field] || field;
        if (selected === 'waves') { cell.style.whiteSpace = 'normal'; cell.style.overflowWrap = 'anywhere'; if (field === 'id') cell.style.width = '4rem'; }
        head.append(cell);
      }
      for (const item of current.items) {
        const row = body.insertRow();
        for (const field of columns[selected]) {
          const cell = row.insertCell(); cell.textContent = item[field] == null ? '—' : String(item[field]);
          cell.style.maxWidth = '30rem'; cell.style.whiteSpace = 'pre-wrap'; cell.style.overflowWrap = 'anywhere';
          if (selected === 'restore_attempts' && field === 'id') button(cell,
            t('Diagnóstico persistido', 'Persisted diagnosis'), () => loadDiagnosis(item.id));
          if (item.report_text_lengths?.[field]) {
            const hint = document.createElement('small'); hint.textContent = t(' · Prévia. ', ' · Preview. '); cell.append(hint);
            textButton(cell, selected, item.id, field);
          }
        }
      }
      viewport.replaceChildren(table); extras.replaceChildren();
      if (current.number === 1) for (const [id, fields] of Object.entries(state.previews)) {
        if (!current.items.some(item => item.id === Number(id))) for (const field of Object.keys(fields)) textButton(extras, selected, Number(id), field);
      }
      update();
    }
    async function request(path, apply) {
      cancel(); busy = true; controller = new AbortController(); const own = ticket; update();
      const done = window.RaijinPanelReads?.progress?.(status, controller.signal) || (() => {});
      previousStatus = status.textContent;
      status.textContent = t('Aguardando detalhes; a página atual permanece disponível.',
        'Waiting for details; the current page remains available.');
      try {
        // These endpoints expose bounded pages or chunks and do not enqueue
        // work. Share the tab's read budget without claiming a legacy SQL
        // aggregation slot or imposing the default short client deadline.
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: controller.signal, priority: 1, visible: alive})
          : await api(path, {signal: controller.signal, readTimeoutMs: 0});
        if (own !== ticket || !alive()) return;
        status.textContent = previousStatus; previousStatus = null;
        apply(result);
      } catch (error) {
        if (own !== ticket || !alive() || error.name === 'AbortError') return;
        previousStatus = null;
        if (error.status === 409) states[selected].changed = true;
        status.textContent = error.message + (error.status === 409 ? t(' Reabra o relatório.', ' Reopen the report.') : t(' A página anterior foi preservada.', ' The previous page was preserved.'));
      } finally {
        done();
        if (own === ticket) { busy = false; controller = null; if (root.isConnected) update(); }
      }
    }
    function navigate(direction) {
      const state = states[selected];
      if (busy || state.changed) return;
      const target = direction === 'previous' ? state.history.at(-1) : {after: state.current.next, number: state.current.number+1};
      if (!target || direction === 'next' && !target.after) return;
      if (target.after === null) { state.history.pop(); state.current = state.first; render(); return; }
      request(`/api/waves/${wave}/report/history/${selected}?`+new URLSearchParams({cursor: target.after, limit: state.limit}), result => {
        if (!Array.isArray(result.items) || result.items.length > state.limit || (result.next !== null && typeof result.next !== 'string') ||
            result.items.some(item => !item || !Number.isSafeInteger(item.id) || item.id < 1)) throw Error(t('Página inválida.', 'Invalid page.'));
        if (direction === 'previous') state.history.pop();
        else { state.history.push({after: state.current.after, number: state.current.number}); if (state.history.length > 20) state.history.shift(); }
        state.current = {...target, items: result.items, next: result.next}; render();
      });
    }
    function loadText(offset, direction, current = textState) {
      if (busy || !current) return;
      request(`/api/waves/${wave}/report/text/${current.kind}/${current.id}/${current.field}?`+new URLSearchParams({offset, limit: 8192}), result => {
        if (result.reference !== 'CURRENT_OPERATIONAL_TEXT' || result.consistency !== 'CURRENT_CHUNK_ONLY' ||
            result.wave_id !== wave || result.entity_type !== current.kind || result.entity_id !== current.id || result.field !== current.field ||
            result.offset !== offset || (result.text !== null && typeof result.text !== 'string') ||
            (typeof result.text === 'string' && Array.from(result.text).length > 8192) ||
            (result.next_offset !== null && (!Number.isSafeInteger(result.next_offset) || result.next_offset <= offset))) throw Error(t('Trecho inválido.', 'Invalid text chunk.'));
        if (direction === 'next') { current.history.push(current.offset); if (current.history.length > 20) current.history.shift(); }
        if (direction === 'previous') current.history.pop();
        if (direction === 'first') current.history = [];
        textState = current;
        current.offset = offset; current.next = result.next_offset;
        textBox.replaceChildren(); const label = document.createElement('p');
        label.textContent = `${t('Texto operacional atual', 'Current operational text')} · #${current.id} · ${current.field} · ${t('posição', 'offset')} ${offset} · ${result.observed_at || '—'}. `+
          t('Cada trecho é uma leitura atual, não um arquivo imutável.', 'Each chunk is a current read, not an immutable file.');
        const pre = document.createElement('pre'); pre.textContent = result.text ?? t('Sem texto atual.', 'No current text.');
        pre.style.whiteSpace = 'pre-wrap'; pre.style.overflowWrap = 'anywhere';
        textBox.append(label, pre);
        button(textBox, t('Primeiro trecho', 'First chunk'), () => loadText(0, 'first'));
        if (current.history.length) button(textBox, t('Trecho anterior', 'Previous chunk'), () => loadText(current.history.at(-1), 'previous'));
        if (current.next !== null) button(textBox, t('Próximo trecho', 'Next chunk'), () => loadText(current.next, 'next'));
      });
    }
    function loadDiagnosis(attempt) {
      if (busy || !Number.isSafeInteger(attempt) || attempt < 1) return;
      request(`/api/waves/${wave}/restore-attempts/${attempt}/diagnosis`, result => {
        const diagnosis = result.diagnosis, reasonUI = window.RaijinWaveReportReasonPages;
        if (result.attempt_id !== attempt || result.wave_id !== wave || !result.publication?.computed_at ||
            !['READY', 'STALE'].includes(result.freshness?.state) ||
            !['READY', 'NO_COMPLETION_REPORT'].includes(result.state) ||
            (diagnosis == null) !== (result.state === 'NO_COMPLETION_REPORT') ||
            (diagnosis && (!reasonUI || typeof diagnosis.summary !== 'string' || typeof diagnosis.recommended_action !== 'string' ||
              !Array.isArray(diagnosis.reasons) || diagnosis.reasons.length > 10 ||
              ![diagnosis.effective_accepted, diagnosis.unexpected_failed, diagnosis.pending_evidence].every(Number.isFinite) ||
              diagnosis.reason_pagination?.attempt_id !== attempt))) throw Error(t('Diagnóstico inválido.', 'Invalid diagnosis.'));
        const section = document.createElement('section'); section.className = 'restore-diagnosis wave-report-historical-diagnosis';
        section.style.overflowWrap = 'anywhere'; section.style.minWidth = '0';
        const title = document.createElement('h4'); title.textContent = `${t('Tentativa', 'Attempt')} #${attempt}`;
        const provenance = document.createElement('p'); provenance.className = 'hint';
        const stamp = document.createElement('span');
        RaijinFreshness.update(stamp, {availability: result.freshness.state === 'READY' ? 'AVAILABLE' : 'STALE',
          computed_at: result.publication.computed_at, version: result.publication.version}, 'restore-diagnosis');
        title.append(stamp);
        provenance.textContent = t('Somente consulta; não reenvia restore nem altera a operação.', 'Read only; does not resubmit restore or change operations.');
        if (result.freshness.state === 'STALE') provenance.textContent += ' '+t(
          'Motivos adicionais aguardam consolidação; consulte o diagnóstico novamente depois.',
          'Additional reasons await consolidation; read this diagnosis again later.');
        section.append(title, provenance);
        if (!diagnosis) {
          const absent = document.createElement('p'); absent.textContent = t('Sem relatório de conclusão importado.', 'No imported completion report.'); section.append(absent);
        } else {
          const summary = document.createElement('p'), recommendation = document.createElement('p'), counts = document.createElement('p');
          summary.textContent = diagnosis.summary; recommendation.textContent = diagnosis.recommended_action;
          counts.textContent = `${t('Aceitos', 'Accepted')}: ${diagnosis.effective_accepted} · ${t('Falhas', 'Failed')}: ${diagnosis.unexpected_failed} · ${t('Sem evidência', 'Pending evidence')}: ${diagnosis.pending_evidence}`;
          section.append(summary, recommendation, counts);
          const scroll = document.createElement('div'); scroll.style.overflowX = 'auto'; scroll.tabIndex = 0;
          const table = document.createElement('table'), head = table.createTHead().insertRow();
          table.style.minWidth = '720px';
          for (const label of [t('Código', 'Code'), 'HTTP', t('Objetos', 'Objects'), t('Mensagem', 'Message'), t('Amostras', 'Samples')]) {
            const cell = document.createElement('th'); cell.textContent = label; head.append(cell);
          }
          table.createTBody().append(reasonUI.reasonRows(diagnosis.reasons)); scroll.append(table); section.append(scroll);
        }
        textState = null; textBox.replaceChildren(section);
        reasonNavigation = null;
        if (diagnosis && result.freshness.state === 'READY') reasonNavigation = reasonUI.attach({wave_id: wave, restore_diagnosis: diagnosis},
          {root: section, content, modal, visibilityRoot: root, isVisible: () => alive() && !busy});
        // A stale cursor cannot prove today's reason revision. Keep the dated
        // first page, but never start paging into a different generation.
      });
    }
    const observer = new MutationObserver(() => {
      if (!alive()) { cancel(); if (root.isConnected) update(); }
      if (!root.isConnected) observer.disconnect();
    });
    observer.observe(content, {childList: true, subtree: true});
    observer.observe(root, {attributes: true, attributeFilter: ['open']});
    if (modal) observer.observe(modal, {attributes: true, attributeFilter: ['class']});
    content.append(root); render();
  }
  window.RaijinWaveReportHistoryPages = {attach};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) { const data = await original(...args); if (data) attach(data); return data; };
})();
