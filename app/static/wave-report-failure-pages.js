/* Frozen current-report failures: bounded previews and explicit full files. */
(() => {
  'use strict';
  const defaults = {
    pointChanged:'The report point changed; reopen the report.',
    invalidPage:'Incompatible failure page.',
    invalidEvidence:'Incompatible evidence or file; reopen the report.',
    continuation:'Continuation did not advance.',
    title:'Transfer failures — persisted sample',
    scope:'Latest {{items}} failed items, in {{groups}} groups. Not the entire inventory. Pages keep the same report point; downloads contain the complete JSON evidence for each group.',
    first:'First failure page',previous:'Previous failure page',next:'Next failure page',reopen:'Reopen report',
    firstHelp:'Show the retained first page without querying again.',
    previousHelp:'Show the previous retained page without querying again.',
    nextHelp:'Read the next bounded page from the same report point.',
    reopenHelp:'Request the wave report again to inspect a newer report point.',
    loading:'Loading failure page…',readFailed:'Unable to read failures.',
    page:'Page {{page}} · {{groups}} group(s) shown.',
    last:'Last page.',changed:'Reference changed; reopen the report.',
    affected:'{{count}} affected object(s)',queueItems:'Queue items (sample): {{ids}}',
    complete:'Complete preview of this evidence.',
    partial:'Partial preview. Additional fields, lists or text are in the complete JSON; they have not been discarded.',
    groupComplete:'Group example. Complete preview of this evidence.',
    groupPartial:'Group example. Partial preview. Additional fields, lists or text are in the complete JSON; they have not been discarded.',
    individual:'Individual evidence ({{count}})',
    download:'Download complete JSON evidence ({{size}} bytes)',
    downloadNamed:'Download complete JSON evidence ({{size}} bytes) · {{filename}}',
    'backend.signatureUnavailable':'Detail signing is unavailable; no repair was started.',
    'backend.generationChanged':'The report generation changed; reopen its details.',
    'backend.replaced':'The displayed report was replaced; reopen its details.',
    'backend.pointChanged':'The report point changed; reopen its details.',
    'backend.outsideCoverage':'Details are outside active coverage; no calculation was started.',
    'backend.ownerChanged':'The report owner or type changed; reopen its details.',
    'backend.signingChanged':'The signature changed during the read; reopen the report.',
    'backend.invalidReference':'Invalid failure reference; reopen the report.',
    'backend.notFound':'Wave not found.',
  };
  const backendKeys = new Map([
    ['Assinatura dos detalhes indisponível; nenhum reparo foi iniciado.','signatureUnavailable'],
    ['A geração do relatório mudou; reabra seus detalhes.','generationChanged'],
    ['O relatório exibido foi substituído; reabra seus detalhes.','replaced'],
    ['O ponto do relatório mudou; reabra seus detalhes.','pointChanged'],
    ['Detalhes fora da cobertura ativa; nenhum cálculo iniciado.','outsideCoverage'],
    ['O proprietário ou tipo do relatório mudou; reabra seus detalhes.','ownerChanged'],
    ['A assinatura mudou durante a leitura; reabra o relatório.','signingChanged'],
    ['Referência de falhas inválida; reabra o relatório.','invalidReference'],
    ['Wave not found','notFound'],
  ]);
  const copy = (key,values={}) => window.t?.('waveFailurePages.'+key,values)
    ?? defaults[key].replace(/{{(\w+)}}/g,(_,name)=>values[name]??'');
  const number = value => value.toLocaleString(window.raijinLocale?.()||'pt-BR');
  const failure = (key,status) => Object.assign(Error(copy(key)),{failureKey:key,...(status?{status}:{})});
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
        throw failure('pointChanged',409);
      }
      if (!Array.isArray(page.items) || page.items.length > info.limit ||
          !(page.next === null || cursor(page.next)) || page.next && page.next === after ||
          page.next && !page.items.length || JSON.stringify(page).length > 800000) {
        throw failure('invalidPage');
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
          throw failure('invalidEvidence');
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
    const copies = new Map();
    const localeController = new AbortController();
    function writeCopy(node,key,values={}) {
      const record = {key,values};
      copies.set(node,record);
      window.raijinExplicitLocale?.(node);
      paint(node,record);
    }
    function paint(node,{key,values}) {
      node.textContent = copy(key,typeof values==='function'?values():values);
      if (node.tagName==='BUTTON') window.RaijinButtonTooltips?.set(node,{
        title:copy(key),description:copy(key+'Help'),
      });
    }
    const heading = document.createElement('summary'), title = document.createElement('span');
    writeCopy(title,'title');heading.append(title);root.append(heading);
    const note = document.createElement('p'); note.className = 'hint';
    writeCopy(note,'scope',() => ({items:number(info.sample_size),groups:number(info.group_count)}));
    const stamp = document.createElement('span');
    RaijinFreshness.update(stamp, {availability: 'AVAILABLE', computed_at: info.sampled_at,
      version: info.source_version}, 'transfer-failures');
    heading.append(stamp);
    root.append(note);
    const controls = document.createElement('div'); controls.className = 'row'; controls.style.flexWrap = 'wrap'; root.append(controls);
    const status = document.createElement('p'); status.setAttribute('role', 'status'); root.append(status);
    window.raijinExplicitLocale?.(status);
    const viewport = document.createElement('div'); viewport.className = 'wave-report-failure-groups'; root.append(viewport);
    let current = {page: initial, number: 1}, history = [], busy = false, changed = false, controller = null, ticket = 0;
    let notice = null, visibleGroups = 0;
    function errorText(error) {
      if (error.failureKey) return copy(error.failureKey);
      const known = backendKeys.get(error.message);
      if (known) return copy('backend.'+known);
      return window.t?.(error.message)||error.message||copy('readFailed');
    }
    function renderStatus() {
      status.textContent = notice?.error
        ? errorText(notice.error)
        : notice?.key ? copy(notice.key)
        : [copy('page',{page:number(current.number),groups:number(visibleGroups)}),
          current.page.next?'':copy('last'),changed?copy('changed'):''].filter(Boolean).join(' ');
    }
    const disclosure = content.querySelector('.wave-error-history');
    const alive = () => root.isConnected && root.open && (!disclosure || disclosure.open) && !modal?.classList.contains('hidden');
    const button = (key, action) => {
      const node = document.createElement('button'); node.type = 'button'; node.className = 'secondary'; writeCopy(node,key);
      node.style.maxWidth = '100%'; node.style.whiteSpace = 'normal'; node.addEventListener('click', action); controls.append(node); return node;
    };
    function cancel() { ticket++; controller?.abort(); controller = null; busy = false; }
    function update() {
      first.disabled = busy || current.number === 1;
      previous.disabled = busy || changed || !history.length;
      next.disabled = busy || changed || !current.page.next;
      reopen.disabled = busy;
    }
    const first = button('first', () => {
      if (busy) return;
      current = {page: initial, number: 1}; history = []; render();
    });
    const previous = button('previous', () => {
      if (busy || changed || !history.length) return;
      current = history.pop(); render();
    });
    const next = button('next', async () => {
      if (busy || changed || !current.page.next || !alive()) return;
      const after = current.page.next, request = ++ticket;
      busy = true; controller = new AbortController(); update();
      const prior = notice;
      controller.signal.addEventListener('abort', () => { notice = prior; renderStatus(); }, {once: true});
      notice = {key:'loading'};renderStatus();
      const done = window.RaijinPanelReads?.progress?.(status, controller.signal) || (() => {});
      try {
        const path = `/api/waves/${wave}/report/failures/page?` + new URLSearchParams({cursor: after, limit: info.limit});
        const result = window.RaijinPanelReads?.fetchLong
          ? await window.RaijinPanelReads.fetchLong(path, {signal: controller.signal, managedRead: true, visible: alive})
          : await window.api(path, {signal: controller.signal, readTimeoutMs: 0});
        if (request !== ticket || !alive()) return;
        validate(result, after);
        if (result.items.length && result.items[0].representative_id >= current.page.items.at(-1).representative_id) {
          throw failure('continuation');
        }
        history.push(current); if (history.length > 3) history.shift(); // At most 5 fixed-size pages including the initial page.
        current = {page: result, number: current.number + 1}; render();
      } catch (error) {
        if (request === ticket && alive() && error.name !== 'AbortError') {
          changed = error.status === 409;
          notice = {error};renderStatus();
        }
      } finally {
        done();
        if (request === ticket) { busy = false; controller = null; if (root.isConnected) update(); }
      }
    });
    const reopen = button('reopen', async () => {
      if (busy || typeof window.report !== 'function') return;
      cancel(); busy = true; update();
      try { await window.report(wave); }
      catch (error) { if (root.isConnected) { notice = {error};renderStatus(); } }
      finally { busy = false; if (root.isConnected) update(); }
    });
    function render() {
      for (const node of copies.keys()) if (viewport.contains(node)) copies.delete(node);
      viewport.replaceChildren();
      const groups = window.raijinFailureSummary?.(current.page.items) || current.page.items;
      visibleGroups = groups.length;notice = null;renderStatus();
      for (const item of groups) {
        const section = document.createElement('section'); section.className = 'wave-report-failure-group';
        const title = document.createElement('h4'); writeCopy(title,'affected',() => ({count:number(item.objects)}));
        const ids = document.createElement('p'); writeCopy(ids,'queueItems',{ids:item.sample_queue_item_ids.join(', ')});
        const preview = document.createElement('p'); preview.className = 'hint';
        const files = item.files || [item.evidence_file];
        writeCopy(preview,files.length>1 ? item.complete?'groupComplete':'groupPartial' : item.complete?'complete':'partial');
        const body = document.createElement('pre'); body.textContent = JSON.stringify(item.evidence, null, 2);
        window.raijinExplicitLocale?.(body);
        body.style.whiteSpace = 'pre-wrap'; body.style.overflowWrap = 'anywhere'; body.style.maxHeight = '16rem'; body.style.overflow = 'auto'; body.tabIndex = 0;
        section.append(title, ids, preview, body);
        let target = section;
        if (files.length > 1) {
          target = document.createElement('details');
          const summary = document.createElement('summary');
          writeCopy(summary,'individual',() => ({count:number(files.length)}));
          target.append(summary); section.append(target);
        }
        for (const file of files) {
          const link = document.createElement('a');
          const fileBytes = BigInt(file.size_bytes), filename = file.filename;
          link.href = `/api/waves/${wave}/report/failures/file?` + new URLSearchParams({cursor: file.cursor});
          link.download = file.filename; link.target = '_blank'; link.rel = 'noopener noreferrer';
          writeCopy(link,files.length>1?'downloadNamed':'download',() => ({
            size:number(fileBytes),filename,
          }));
          target.append(link,document.createElement('br'));
        }
        viewport.append(section);
      }
      update();
    }
    if (disclosure) disclosure.append(root);
    else content.prepend(root);
    render();
    function localize() {
      if (!root.isConnected) return;
      for (const [node,record] of copies) if (node.isConnected) paint(node,record);
      renderStatus();
    }
    document.addEventListener('raijin:language-changed',localize,{signal:localeController.signal});
    window.raijinI18nReady?.then(localize,() => {});
    disclosure?.addEventListener('toggle', () => { if (!disclosure.open) { cancel(); update(); } });
    root.addEventListener('toggle', () => { if (!root.open) { cancel(); update(); } });
    const observer = new MutationObserver(() => {
      if (!alive()) { cancel(); if (root.isConnected) update(); }
      if (!root.isConnected) { observer.disconnect();localeController.abort();copies.clear(); }
    });
    observer.observe(modal || content, {childList: true, subtree: true, attributes: true, attributeFilter: ['class']});
  }
  window.RaijinWaveReportFailurePages = {attach};
  const original = window.report;
  if (typeof original === 'function') window.report = async function(...args) {
    const data = await original(...args); if (data) attach(data); return data;
  };
})();
