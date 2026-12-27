(() => {
  'use strict';
  const modal = document.querySelector('#monitor-overview');
  const refresh = modal.querySelector('[data-refresh]');
  const close = modal.querySelector('[data-close]');
  const expressOnly = modal.querySelector('[data-p0-only]');
  const included = wave => !expressOnly.checked || wave.express_p0 === true;
  const note = modal.querySelector('[role=status]');
  const viewport = modal.querySelector('.raijin-list-viewport');
  const copy = (key, values) => window.t('waveOverview.' + key, values);
  const visible = () => !modal.classList.contains('hidden');
  let rows = null, controller, progress, stale, failed;
  let sort = 'expiry', direction = 1;

  function write(node, value) {
    window.raijinExplicitLocale(node);
    node.textContent = value;
  }
  function expiry(wave) {
    if (!wave.expiry_clock?.has_restore || wave.expiry_window?.pending_files === 0) return null;
    const date = Date.parse(wave.expiry_clock.expires_at);
    return Number.isFinite(date) ? date : null;
  }
  function deadline(wave) {
    const date = expiry(wave);
    if (date !== null) return new Date(date).toLocaleString(window.raijinLocale());
    const pending = wave.expiry_window;
    if (!wave.expiry_clock?.has_restore || pending?.pending_files === 0) return '—';
    return window.t(pending?.pending_files > 0 && pending.untimed_files === pending.pending_files
      ? 'restoreMonitor.expiryUntimed' : 'restoreMonitor.expiryUnknown');
  }
  const state = wave => window.raijinRestoreStatePresentation(wave.operational_state || wave.status);
  const columns = {
    project: wave => wave.project_name || null,
    wave: wave => wave.wave_id,
    expiry,
    size: wave => wave.total_bytes,
    files: wave => wave.total_files,
    status: wave => state(wave)[1],
  };
  function renderRow(wave) {
    const tr = document.createElement('tr');
    write(tr.insertCell(), wave.project_name || '—');
    write(tr.insertCell(), '#' + wave.wave_id + ' ' + (wave.wave_name || ''));
    window.RaijinPriorityBadge?.markWave(tr.cells[1], wave);
    write(tr.insertCell(), deadline(wave));
    const tiers = Object.entries(wave.tier_totals || {}).sort(([a],[b]) => a.localeCompare(b));
    for (const [key, format] of [['bytes', bytes], ['objects', fmt]]) {
      const cell = tr.insertCell();
      if (!tiers.length) write(cell, '—');
      for (const [name, values] of tiers) {
        const line = document.createElement('div');
        line.className = 'tier';
        const label = document.createElement('span'), value = document.createElement('strong');
        write(label, name);
        write(value, values[key] == null ? '—' : format(values[key]));
        line.append(label, value);
        cell.append(line);
      }
    }
    const [tone, label] = state(wave);
    const tag = document.createElement('span');
    tag.className = 'status-tooltip-tag status-' + tone;
    write(tag, label);
    tr.insertCell().append(tag);
    return tr;
  }
  const pager = window.RaijinListPagination.mountHeight(viewport, {renderRow, getKey: wave => wave.wave_id});
  const headers = Object.keys(columns).map(key => {
    const th = document.createElement('th'), button = document.createElement('button');
    th.scope = 'col';
    button.type = 'button';
    button.onclick = () => {
      direction = key === sort ? -direction : 1;
      sort = key;
      draw(true);
    };
    th.append(button);
    modal.querySelector('thead tr').append(th);
    return {key, th, button};
  });
  function message(size = 0) {
    note.classList.toggle('warning', failed || stale);
    if (controller) return write(note, progress ? copy('progress', progress) : window.t('restoreMonitor.loading'));
    if (failed) return write(note, copy(rows ? 'refreshError' : 'error'));
    const count = size ? window.t('restoreMonitor.loaded', {count: fmt(size)}) : copy(expressOnly.checked ? 'noExpress' : 'empty');
    write(note, [stale && copy('stale'), count, size && copy('totals')].filter(Boolean).join(' · '));
  }
  function draw(reset = false) {
    write(modal.querySelector('#monitor-overview-title'), copy('title'));
    const help = modal.querySelector('h2 .help');
    help.dataset.popupText = copy('help');
    help.setAttribute('aria-label', copy('help'));
    write(close, window.t('Fechar'));
    write(refresh, window.t('Atualizar'));
    write(expressOnly.nextElementSibling, copy('expressOnly'));
    for (const {key, th, button} of headers) {
      const active = key === sort;
      if (active) th.setAttribute('aria-sort', direction === 1 ? 'ascending' : 'descending');
      else th.removeAttribute('aria-sort');
      write(button, copy(key) + (active ? direction === 1 ? ' ↑' : ' ↓' : ' ↕'));
      const action = copy(active && direction === 1 ? 'descending' : 'ascending');
      button.setAttribute('aria-label', copy(key) + ': ' + action);
      window.RaijinButtonTooltips?.set(button, {title: copy(key), description: action});
    }
    const collator = new Intl.Collator(window.raijinLocale(), {numeric:true, sensitivity:'base'});
    const value = columns[sort];
    const ordered = (rows || []).filter(included).sort((a,b) => {
      const x = value(a), y = value(b);
      if (x == null || y == null) return Number(x == null) - Number(y == null) || a.wave_id - b.wave_id;
      return direction * (typeof x === 'number' ? x - y : collator.compare(x,y)) || a.wave_id - b.wave_id;
    });
    pager.set(ordered, {reset});
    message(ordered.length);
  }
  async function load() {
    if (controller) return;
    controller = new AbortController();
    const {signal} = controller;
    refresh.disabled = true;
    progress = null;
    failed = false;
    draw();
    try {
      const next = new Map();
      let first, outdated = false;
      for (let page = 1; ; page++) {
        const data = await window.RaijinPanelReads.fetchLong('/api/restore-monitor?overview=true&limit=5&page=' + page,
          {signal, managedRead:true, globalRead:true, visible, visibilityTarget:modal});
        if (signal.aborted) return;
        first ??= data;
        // Never show a partial list as complete if membership changes between reads.
        if (data.page !== page || data.project_id != null || !Number.isInteger(data.total_items) ||
            ![5,128].includes(data.page_size) || data.total_pages !== Math.max(1, Math.ceil(data.total_items / data.page_size)) ||
            data.total_items !== first.total_items || data.page_size !== first.page_size ||
            data.total_pages !== first.total_pages || data.read_model?.generation !== first.read_model?.generation ||
            data.items.length !== Math.min(data.page_size, data.total_items - next.size)) throw Error('Changed page');
        outdated ||= data.read_model?.availability === 'STALE';
        for (const wave of data.items) {
          if (next.has(wave.wave_id)) throw Error('Changed membership');
          next.set(wave.wave_id, wave);
        }
        if (page === first.total_pages) break;
        if (!data.items.length || next.size >= first.total_items) throw Error('Invalid page');
        progress = {loaded:fmt(next.size), total:fmt(first.total_items)};
        message();
      }
      if (next.size !== first.total_items) throw Error('Incomplete overview');
      rows = [...next.values()];
      stale = outdated;
    } catch {
      if (!signal.aborted) failed = true;
    } finally {
      if (!signal.aborted) {
        controller = null;
        refresh.disabled = false;
        draw();
      }
    }
  }
  refresh.onclick = load;
  expressOnly.onchange = () => draw(true);
  close.onclick = () => closeModal('#monitor-overview');
  modal.onclick = event => { if (event.target === modal) close.click(); };
  modal.addEventListener('raijin:modal-closed', () => {
    controller?.abort();
    controller = rows = null;
    expressOnly.checked = false;
    stale = false;
    pager.set([], {reset:true});
    modal._returnFocus = document.querySelector('#monitor-overview-open');
  });
  function bind(button) {
    if (!button) return;
    write(button, copy('title'));
    window.RaijinButtonTooltips?.set(button, {title:copy('title'), description:copy('open')});
    button.onclick = () => {
      openModal('#monitor-overview');
      close.focus();
      load();
    };
  }
  document.addEventListener('raijin:language-changed', () => {
    bind(document.querySelector('#monitor-overview-open'));
    if (visible()) draw();
  });
  window.RaijinWaveOverview = {bind};
})();
