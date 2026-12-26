/* Frozen current-report failures: bounded previews and explicit full files. */
(() => {
  'use strict';
  const t = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const id = value => Number.isSafeInteger(value) && value > 0;
  const cursor = value => typeof value === 'string' && /^[A-Za-z0-9_-]+\.[a-f0-9]{64}$/.test(value) && value.length <= 2048;
  const hex = (value, length) => typeof value === 'string' && new RegExp(`^[a-f0-9]{${length}}$`).test(value);
  const count = value => Number.isSafeInteger(value) && value >= 0 && value <= 1000;
  function attach(data) {
    const info = data?.failure_pages;
    if (!info || info.protocol !== 2 || info.wave_id !== data.wave_id || !id(data.wave_id) ||
        !hex(info.generation, 32) || !id(info.source_version) || typeof info.sampled_at !== 'string' ||
        !count(info.sample_size) || !count(info.group_count) || info.group_count > info.sample_size ||
        !Number.isInteger(info.limit) || info.limit < 1 || info.limit > 10) return;
    const content = document.querySelector('#wave-report-content'), modal = document.querySelector('#wave-report-modal');
    if (!content || content.querySelector('.wave-report-failure-pages')) return;
    const wave = data.wave_id;
    const validate = (page, after = null) => {
      if (page?.generation !== info.generation || page.source_version !== info.source_version ||
          page.sampled_at !== info.sampled_at || page.sample_size !== info.sample_size ||
          page.group_count !== info.group_count || page.protocol !== 2 || page.wave_id !== wave) {
        throw Object.assign(Error(t('O ponto do relatório mudou; reabra o relatório.', 'The report point changed; reopen the report.')), {status: 409});
      }
      if (!Array.isArray(page.items) || page.items.length > info.limit ||
          !(page.next === null || cursor(page.next)) || page.next && page.next === after ||
          page.next && !page.items.length || JSON.stringify(page).length > 800000) {
        throw Error(t('Página de falhas incompatível.', 'Incompatible failure page.'));
      }
      let before = Infinity;
      for (const item of page.items) {
        const file = item?.evidence_file;
        if (!item || !id(item.representative_id) || item.representative_id >= before ||
            !count(item.objects) || !item.objects || typeof item.complete !== 'boolean' ||
            !item.evidence || typeof item.evidence !== 'object' || Array.isArray(item.evidence) ||
            !Array.isArray(item.sample_queue_item_ids) || item.sample_queue_item_ids.length > 5 ||
            !item.sample_queue_item_ids.every(id) || !hex(item.signature, 64) || !file || !cursor(file.cursor) ||
            file.filename !== `wave-${wave}-failure-${item.representative_id}.json` || file.media_type !== 'application/json' ||
            typeof file.size_bytes !== 'string' || !/^[1-9][0-9]{0,18}$/.test(file.size_bytes)) {
          throw Error(t('Evidência ou arquivo incompatível; reabra o relatório.', 'Incompatible evidence or file; reopen the report.'));
        }
        before = item.representative_id;
      }
      return page;
    };
    let initial;
    try { initial = validate({...info, items: data.transfer_failure_evidence}); }
    catch (_) { return; } // Leave legacy evidence intact if the new contract is unavailable.
    for (const old of content.querySelectorAll('.transfer-failure-evidence')) old.remove();
    const root = document.createElement('details'); root.className = 'wave-report-failure-pages'; root.open = true;
    root.style.minWidth = '0'; root.style.overflowWrap = 'anywhere'; root.style.marginBottom = '1rem';
    const heading = document.createElement('summary');
    heading.textContent = t('Falhas de transferência — amostra persistida', 'Transfer failures — persisted sample'); root.append(heading);
    const note = document.createElement('p'); note.className = 'hint';
    note.textContent = `${t('Últimos', 'Latest')} ${info.sample_size} ${t('itens com falha, em', 'failed items, in')} ` +
      `${info.group_count} ${t('grupos. Não representa todo o inventário.', 'groups. Not the entire inventory.')} ` +
      t('As páginas mantêm o mesmo ponto do relatório; o download entrega a evidência JSON completa de cada grupo.',
        'Pages keep the same report point; downloads contain the complete JSON evidence for each group.');
    const stamp = document.createElement('span');
    RaijinFreshness.update(stamp, {availability: 'AVAILABLE', computed_at: info.sampled_at,
      version: info.source_version}, 'transfer-failures');
    heading.append(stamp);
    root.append(note);
    const controls = document.createElement('div'); controls.className = 'row'; controls.style.flexWrap = 'wrap'; root.append(controls);
    const status = document.createElement('p'); status.setAttribute('role', 'status'); root.append(status);
    const viewport = document.createElement('div'); viewport.className = 'wave-report-failure-groups'; root.append(viewport);
    let current = {page: initial, number: 1}, history = [], busy = false, changed = false, controller = null, ticket = 0;
    const disclosure = content.querySelector('.wave-error-history');
    const alive = () => root.isConnected && root.open && (!disclosure || disclosure.open) && !modal?.classList.contains('hidden');
    const button = (label, action) => {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary'; node.textContent = label;
      node.style.maxWidth = '100%'; node.style.whiteSpace = 'normal'; node.addEventListener('click', action); controls.append(node); return node;
    };
    function cancel() { ticket++; controller?.abort(); controller = null; busy = false; }
    function update() {
      first.disabled = busy || current.number === 1;
      previous.disabled = busy || changed || !history.length;
      next.disabled = busy || changed || !current.page.next;
      reopen.disabled = busy;
    }
    const first = button(t('Primeira página de falhas', 'First failure page'), () => {
      if (busy) return;
      current = {page: initial, number: 1}; history = []; render();
    });
    const previous = button(t('Página anterior de falhas', 'Previous failure page'), () => {
      if (busy || changed || !history.length) return;
      current = history.pop(); render();
    });
    const next = button(t('Próxima página de falhas', 'Next failure page'), async () => {
      if (busy || changed || !current.page.next || !alive()) return;
      const after = current.page.next, request = ++ticket;
      busy = true; controller = new AbortController(); update();
      const prior = status.textContent;
      controller.signal.addEventListener('abort', () => { status.textContent = prior; }, {once: true});
      status.textContent = t('Carregando página de falhas…', 'Loading failure page…');
      const done = window.RaijinPanelReads?.progress?.(status, controller.signal) || (() => {});
      try {
        const path = `/api/waves/${wave}/report/failures/page?` + new URLSearchParams({cursor: after, limit: info.limit});
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: controller.signal, managedRead: true, visible: alive})
          : await window.api(path, {signal: controller.signal, readTimeoutMs: 0});
        if (request !== ticket || !alive()) return;
        validate(result, after);
        if (result.items.length && result.items[0].representative_id >= current.page.items.at(-1).representative_id) {
          throw Error(t('A continuação não avançou.', 'Continuation did not advance.'));
        }
        history.push(current); if (history.length > 3) history.shift(); // At most 5 fixed-size pages including the initial page.
        current = {page: result, number: current.number + 1}; render();
      } catch (error) {
        if (request === ticket && alive() && error.name !== 'AbortError') {
          changed = error.status === 409;
          status.textContent = error.message || t('Não foi possível consultar as falhas.', 'Unable to read failures.');
        }
      } finally {
        done();
        if (request === ticket) { busy = false; controller = null; if (root.isConnected) update(); }
      }
    });
    const reopen = button(t('Reabrir relatório', 'Reopen report'), async () => {
      if (busy || typeof window.report !== 'function') return;
      cancel(); busy = true; update();
      try { await window.report(wave); }
      catch (error) { if (root.isConnected) status.textContent = error.message; }
      finally { busy = false; if (root.isConnected) update(); }
    });
    function render() {
      viewport.replaceChildren();
      const groups = window.raijinFailureSummary?.(current.page.items) || current.page.items;
      status.textContent = `${t('Página', 'Page')} ${current.number} · ${groups.length} ` +
        t('grupo(s) exibido(s).', 'group(s) shown.') + (current.page.next ? '' : t(' Última página.', ' Last page.')) +
        (changed ? t(' Referência alterada; reabra o relatório.', 'Reference changed; reopen the report.') : '');
      for (const item of groups) {
        const section = document.createElement('section'); section.className = 'wave-report-failure-group';
        const title = document.createElement('h4'); title.textContent = `${item.objects} ${t('objeto(s) afetado(s)', 'affected object(s)')}`;
        const ids = document.createElement('p'); ids.textContent = `${t('Itens de fila (amostra)', 'Queue items (sample)')}: ${item.sample_queue_item_ids.join(', ')}`;
        const preview = document.createElement('p'); preview.className = 'hint';
        preview.textContent = item.complete ? t('Prévia completa desta evidência.', 'Complete preview of this evidence.') :
          t('Prévia parcial. Campos, listas ou textos adicionais estão no JSON completo; não foram descartados.',
            'Partial preview. Additional fields, lists or text are in the complete JSON; they have not been discarded.');
        const body = document.createElement('pre'); body.textContent = JSON.stringify(item.evidence, null, 2);
        body.style.whiteSpace = 'pre-wrap'; body.style.overflowWrap = 'anywhere'; body.style.maxHeight = '16rem'; body.style.overflow = 'auto'; body.tabIndex = 0;
        section.append(title, ids, preview, body);
        const files = item.files || [item.evidence_file];
        let target = section;
        if (files.length > 1) {
          preview.prepend(t('Exemplo do grupo. ', 'Group example. '));
          target = document.createElement('details');
          const summary = document.createElement('summary');
          summary.textContent = t('Evidências individuais', 'Individual evidence') + ' (' + files.length + ')';
          target.append(summary); section.append(target);
        }
        for (const file of files) {
          const link = document.createElement('a');
          link.href = `/api/waves/${wave}/report/failures/file?` + new URLSearchParams({cursor: file.cursor});
          link.download = file.filename; link.target = '_blank'; link.rel = 'noopener noreferrer';
          link.textContent = `${t('Baixar evidência JSON completa', 'Download complete JSON evidence')} (${file.size_bytes} bytes)`;
          if (files.length > 1) link.textContent += ' · ' + file.filename;
          target.append(link,document.createElement('br'));
        }
        viewport.append(section);
      }
      update();
    }
    if (disclosure) disclosure.append(root);
    else content.prepend(root);
    render();
    disclosure?.addEventListener('toggle', () => { if (!disclosure.open) { cancel(); update(); } });
    root.addEventListener('toggle', () => { if (!root.open) { cancel(); update(); } });
    const observer = new MutationObserver(() => {
      if (!alive()) { cancel(); if (root.isConnected) update(); }
      if (!root.isConnected) observer.disconnect();
    });
    observer.observe(modal || content, {childList: true, subtree: true, attributes: true, attributeFilter: ['class']});
  }
  window.RaijinWaveReportFailurePages = {attach};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) {
    const data = await original(...args); if (data) attach(data); return data;
  };
})();
