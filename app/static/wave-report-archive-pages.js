/* Frozen evidence only. Explicit, bounded pages; never follow live histories. */
(() => {
  'use strict';
  const t = (pt, en) => window.raijinLocale?.() === 'en-US' ? en : pt;
  const integer = value => Number.isSafeInteger(value) && value >= 0;
  const cursor = value => typeof value === 'string' && value.length > 0 && value.length <= 2048;
  const fields = new Set(['report_json', 'objects_json']);
  const own = (object, key) => object != null && Object.prototype.hasOwnProperty.call(object, key);
  function at(owner, path) {
    let value = owner;
    for (const key of path) {
      if (!own(value, key)) throw Error(t('Prévia histórica incompatível.', 'Incompatible saved preview.'));
      value = value[key];
    }
    return value;
  }
  function markers(details, owner) {
    if (!details || !Array.isArray(details.collections) || !Array.isArray(details.texts) ||
        details.collections.length + details.texts.length > 2048) throw Error(t('Índice histórico inválido.', 'Invalid saved index.'));
    return [...details.collections.map(item => ({...item, type: 'children'})),
      ...details.texts.map(item => ({...item, type: 'text'}))].map(item => {
      if (!fields.has(item.field) || !integer(item.node_id) || item.node_id < 1 || !cursor(item.cursor) ||
          !Array.isArray(item.path) || item.path.length > 68 || item.path.some(key => typeof key !== 'string' && !integer(key))) {
        throw Error(t('Referência histórica inválida.', 'Invalid saved reference.'));
      }
      const value = at(owner, item.path);
      if (item.type === 'text' ? (typeof value !== 'string' || !integer(item.total_chars) ||
          !integer(item.returned_chars) || item.returned_chars >= item.total_chars || Array.from(value).length !== item.returned_chars) :
        (item.kind !== 'array' || !Array.isArray(value) || !integer(item.total) || !integer(item.returned) ||
          !integer(item.seen) || item.seen !== item.returned || value.length !== item.returned || item.returned >= item.total)) {
        throw Error(t('Conteúdo histórico incompatível.', 'Incompatible saved content.'));
      }
      return {marker: item, owner, value};
    });
  }
  function attach(data) {
    const info = data?.archive_pages;
    if (!info || info.protocol !== 1 || info.wave_id !== data.wave_id || !integer(data.wave_id) || data.wave_id < 1 ||
        typeof info.generation !== 'string' || !integer(info.source_version) || typeof info.computed_at !== 'string') return;
    const content = document.querySelector('#wave-report-content'), modal = document.querySelector('#wave-report-modal');
    if (!content || content.querySelector('.wave-report-archive-pages')) return;
    const wave = data.wave_id, root = document.createElement('details'); root.className = 'wave-report-archive-pages';
    root.style.marginTop = '1rem'; root.style.minWidth = '0'; root.style.overflowWrap = 'anywhere';
    const heading = document.createElement('summary');
    heading.textContent = t('Evidência histórica: coleções e textos completos', 'Saved evidence: collections and full text'); root.append(heading);
    const note = document.createElement('p'); note.className = 'hint';
    const stamp = document.createElement('span');
    RaijinFreshness.update(stamp, {availability: 'AVAILABLE', computed_at: info.computed_at,
      version: info.source_version}, 'saved-evidence');
    heading.append(stamp);
    note.textContent = t(
      'As prévias não são o relatório completo. Consulte cada continuação explicitamente; a navegação não altera totais nem consulta tarefas atuais.',
      'Previews are not the complete report. Read each continuation explicitly; navigation does not change totals or read current tasks.');
    root.append(note);
    const download = content.querySelector(`a[download="wave-${wave}-report.json"]`);
    if (download) {
      download.textContent = t('Baixar prévia JSON (não é o relatório completo)', 'Download JSON preview (not the complete report)');
      download.dataset.popupText = note.textContent;
    }
    if (info.files !== undefined) {
      const files = document.createElement('section'); files.className = 'wave-report-archive-files'; root.append(files);
      const formats = {report_json: ['saved-report.json', 'application/json', t('Baixar JSON original preservado', 'Download original saved JSON')],
        objects_json: ['saved-objects.json', 'application/json', t('Baixar objetos JSON preservados', 'Download saved objects JSON')],
        manifest_csv: ['saved-manifest.csv', 'text/csv', t('Baixar manifesto CSV preservado', 'Download saved CSV manifest')]};
      if (!Array.isArray(info.files) || info.files.length !== 3 || new Set(info.files.map(file => file?.field)).size !== 3 ||
          info.files.some(file => !file || !own(formats, file.field) || !cursor(file.cursor) ||
            file.filename !== `wave-${wave}-${formats[file.field][0]}` || file.media_type !== formats[file.field][1] ||
            typeof file.size_bytes !== 'string' || !/^(0|[1-9][0-9]{0,18})$/.test(file.size_bytes))) {
        files.textContent = t('Referências dos arquivos indisponíveis; reabra o relatório.', 'File references unavailable; reopen the report.');
      } else {
        const description = document.createElement('p'); description.className = 'hint';
        description.textContent = t('Arquivos integrais, tal como preservados na captura. O status interno pode ser anterior à recuperação. O download não recalcula nem carrega o arquivo inteiro na console.',
          'Complete files as preserved at capture. Their internal status may predate recovery. Downloads do not recalculate or load the entire file in the console.');
        files.append(description);
        for (const file of info.files) {
          const line = document.createElement('p'), link = document.createElement('a');
          link.href = `/api/waves/${wave}/report/archive/file?` + new URLSearchParams({cursor: file.cursor});
          link.download = file.filename; link.target = '_blank'; link.rel = 'noopener noreferrer';
          link.textContent = `${formats[file.field][2]} (${file.size_bytes} bytes)`; line.append(link); files.append(line);
        }
      }
    }
    const controls = document.createElement('div'); controls.className = 'row'; root.append(controls);
    const status = document.createElement('p'); status.setAttribute('role', 'status'); root.append(status);
    const viewport = document.createElement('pre'); viewport.className = 'wave-report-archive-value';
    viewport.style.whiteSpace = 'pre-wrap'; viewport.style.overflowWrap = 'anywhere'; viewport.style.maxWidth = '100%';
    viewport.tabIndex = 0; root.append(viewport);
    const catalogLabel = document.createElement('p'), catalog = document.createElement('div'), catalogControls = document.createElement('div');
    catalog.className = 'wave-report-archive-catalog'; catalogControls.className = 'row'; root.append(catalogLabel, catalog, catalogControls);
    let initial, entries = [], index = 0, selected = null, busy = false, changed = false, controller = null, ticket = 0;
    const alive = () => root.isConnected && root.open && !modal?.classList.contains('hidden');
    const button = (parent, label, action) => {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary'; node.textContent = label;
      node.style.maxWidth = '100%'; node.style.whiteSpace = 'normal'; node.style.overflowWrap = 'anywhere';
      node.addEventListener('click', action); parent.append(node); return node;
    };
    function cancel() { ticket++; controller?.abort(); controller = null; busy = false; }
    function update() {
      first.disabled = busy || !selected || selected.current.number === 1;
      previous.disabled = busy || changed || !selected?.history.length;
      next.disabled = busy || changed || !selected?.current.next;
      save.disabled = busy || !selected; reopen.disabled = busy;
    }
    const first = button(controls, t('Primeira prévia', 'First preview'), () => {
      if (busy || !selected) return;
      selected.current = selected.first; selected.history = []; render();
    });
    const previous = button(controls, t('Página anterior', 'Previous page'), () => navigate('previous'));
    const next = button(controls, t('Próxima página', 'Next page'), () => navigate('next'));
    button(controls, t('Lista inicial de detalhes', 'Initial detail list'), () => { cancel(); showCatalog(initial); update(); });
    const save = button(controls, t('Baixar somente esta página', 'Download this page only'), () => {
      if (!selected || busy) return;
      const blob = new Blob([JSON.stringify({reference: 'ARCHIVED_REPORT_PAGE', complete_report: false, wave_id: wave,
        path: selected.marker.path, page: selected.current.number, data: selected.current.payload}, null, 2)], {type: 'application/json'});
      const url = URL.createObjectURL(blob), link = document.createElement('a'); link.href = url;
      link.download = `wave-${wave}-saved-page-${selected.current.number}.json`; link.click(); setTimeout(() => URL.revokeObjectURL(url), 0);
    });
    const reopen = button(controls, t('Reabrir relatório', 'Reopen report'), async () => {
      if (busy || typeof window.report !== 'function') return;
      cancel(); busy = true; update();
      try { await window.report(wave); } catch (error) { if (root.isConnected) status.textContent = error.message; }
      finally { busy = false; if (root.isConnected) update(); }
    });
    function showCatalog(values, offset = 0) {
      entries = values; index = offset; catalog.replaceChildren(); catalogControls.replaceChildren();
      catalogLabel.textContent = `${t('Continuações disponíveis', 'Available continuations')}: ${values.length} · ` +
        t('até 20 referências por página.', 'up to 20 references per page.');
      for (const entry of values.slice(index, index + 20)) {
        const label = `${entry.marker.type === 'text' ? t('Texto', 'Text') : t('Coleção', 'Collection')}: ` + JSON.stringify(entry.marker.path);
        const node = button(catalog, label, () => choose(entry)); node.style.display = 'block'; node.style.marginBottom = '.3rem';
      }
      if (index) button(catalogControls, t('Referências anteriores', 'Previous references'), () => showCatalog(entries, Math.max(0, index - 20)));
      if (index + 20 < values.length) button(catalogControls, t('Mais referências', 'More references'), () => showCatalog(entries, index + 20));
    }
    function choose(entry) {
      cancel(); const marker = entry.marker;
      const prefix = other => other.marker.field === marker.field && other.marker.path.length > marker.path.length &&
        marker.path.every((key, ordinal) => other.marker.path[ordinal] === key);
      const nested = markers({collections: entry.owner.archive_pages?.collections || entry.owner.details?.collections || [],
        texts: entry.owner.archive_pages?.texts || entry.owner.details?.texts || []}, entry.owner).filter(prefix);
      const firstPage = {payload: entry.value, value: entry.value, next: marker.cursor, after: null, number: 1, nested,
        seen: marker.type === 'text' ? marker.returned_chars : marker.seen};
      selected = {marker, first: firstPage, current: firstPage, history: []}; render();
    }
    function render() {
      if (!selected) { update(); return; }
      const current = selected.current, marker = selected.marker;
      status.textContent = `${JSON.stringify(marker.path)} · ${t('Página', 'Page')} ${current.number} · ` +
        `${current.seen}/${marker.type === 'text' ? marker.total_chars : marker.total} ` +
        (marker.type === 'text' ? t('caracteres percorridos.', 'characters traversed.') : t('registros percorridos.', 'records traversed.')) +
        (current.next ? '' : t(' Última página.', ' Last page.')) + (changed ? t(' Referência alterada; reabra o relatório.', 'Reference changed; reopen report.') : '');
      viewport.textContent = marker.type === 'text' ? current.value : JSON.stringify(current.value, null, 2);
      showCatalog(current.nested.length ? current.nested : initial); update();
    }
    function validate(result, target) {
      const marker = selected.marker;
      if (!result || result.publication?.generation !== info.generation || result.publication?.source_version !== info.source_version) {
        throw Object.assign(Error(t('Referência histórica alterada.', 'Saved reference changed.')), {status: 409});
      }
      if (result.kind !== marker.type || result.field !== marker.field || result.node_id !== marker.node_id ||
          !(result.next === null || cursor(result.next)) || result.next === target.after || JSON.stringify(result).length > 1000000) {
        throw Error(t('Página histórica inválida.', 'Invalid saved page.'));
      }
      if (marker.type === 'text') {
        if (typeof result.text !== 'string' || !Array.from(result.text).length || Array.from(result.text).length > 8192 || !integer(result.read_chars) ||
            result.total_chars !== marker.total_chars || result.read_chars > result.total_chars ||
            result.read_chars !== (target.before === undefined ? target.seen : target.before + Array.from(result.text).length) ||
            (result.next === null) !== (result.read_chars === result.total_chars)) throw Error(t('Texto histórico inválido.', 'Invalid saved text.'));
        return {payload: result, value: result.text, next: result.next, seen: result.read_chars, nested: []};
      }
      if (result.container !== marker.kind || result.total !== marker.total || !integer(result.seen) ||
          result.seen > result.total || !Array.isArray(result.items) || result.items.length > 10 || result.returned !== result.items.length ||
          !result.returned || result.seen !== (target.before === undefined ? target.seen : target.before + result.returned) ||
          (result.next === null) !== (result.seen === result.total) || result.items.some(item => !item || !own(item, 'value'))) {
        throw Error(t('Coleção histórica inválida.', 'Invalid saved collection.'));
      }
      return {payload: result, value: result.items.map(item => item.value), next: result.next, seen: result.seen,
        nested: markers(result.details, result)};
    }
    async function navigate(direction) {
      if (busy || changed || !selected) return;
      const current = selected.current;
      const target = direction === 'previous' ? selected.history.at(-1) : {after: current.next, number: current.number + 1, before: current.seen};
      if (!target || direction === 'next' && !target.after) return;
      if (target.after === null) { selected.history.pop(); selected.current = selected.first; render(); return; }
      cancel(); busy = true; controller = new AbortController(); const ownTicket = ticket; update();
      const prior = status.textContent;
      controller.signal.addEventListener('abort', () => { status.textContent = prior; }, {once: true});
      status.textContent = t('Carregando página do arquivo…', 'Loading archive page…');
      const done = window.RaijinPanelReads?.progress?.(status, controller.signal) || (() => {});
      try {
        const path = `/api/waves/${wave}/report/archive/page?` + new URLSearchParams({cursor: target.after});
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: controller.signal, managedRead: true, visible: alive})
          : await api(path, {signal: controller.signal, readTimeoutMs: 0});
        if (ownTicket !== ticket || !alive()) return;
        const page = validate(result, target);
        if (direction === 'previous') selected.history.pop();
        else { selected.history.push({after: current.after, number: current.number, seen: current.seen}); if (selected.history.length > 20) selected.history.shift(); }
        selected.current = {...target, ...page}; render();
      } catch (error) {
        if (ownTicket !== ticket || !alive() || error.name === 'AbortError') return;
        if (error.status === 409) changed = true;
        status.textContent = error.message + t(' A página anterior foi preservada.', ' The previous page was preserved.');
      } finally {
        done();
        if (ownTicket === ticket) { busy = false; controller = null; if (root.isConnected) update(); }
      }
    }
    try { initial = markers(info, data); }
    catch (error) { status.textContent = error.message; initial = []; }
    const observer = new MutationObserver(() => {
      if (!alive()) { cancel(); if (root.isConnected) update(); }
      if (!root.isConnected) observer.disconnect();
    });
    observer.observe(content, {childList: true, subtree: true});
    observer.observe(root, {attributes: true, attributeFilter: ['open']});
    if (modal) observer.observe(modal, {attributes: true, attributeFilter: ['class']});
    content.append(root); showCatalog(initial); update();
    if (!initial.length && !status.textContent) status.textContent = t('Sem caudas de coleções ou textos nesta prévia.', 'No additional collection or text pages in this preview.');
  }
  window.RaijinWaveReportArchivePages = {attach};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) { const data = await original(...args); if (data) attach(data); return data; };
})();
