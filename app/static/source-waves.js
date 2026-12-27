// Presentation only. One server page owns all metrics and action state.
(() => {
  const copy = (key, values) => window.t('sourceWaves.' + key, values);
  const locale = () => window.raijinLocale();
  const metric = (value, format = fmt) => value == null ? '—' : format(value);
  const date = stamp => stamp && Number.isFinite(Date.parse(stamp))
    ? new Date(stamp).toLocaleString(locale()) : '—';
  const help = (text, label = text) =>
    `<span class="help" tabindex="0" data-popup-text="${escape(text)}" aria-label="${escape(label)}">i</span>`;
  const details = row => {
    const fields = [
      ['description', row.configuration_description || '—'],
      ['created', date(row.created_at)], ['requested', date(row.requested_at)],
      ['completed', date(row.completed_at)], ['work', metric(row.work_seconds, duration)],
      ['available', metric(row.available)], ['retry', metric(row.retry)], ['reading', date(row.observed_at)]
    ];
    const title = copy('details', {id:row.id});
    return help([title, ...fields.map(([key,value]) => copy(key) + ': ' + value)].join('\n'));
  };
  function tick(panel) {
    const now = Date.now();
    for (const clock of panel.querySelectorAll('[data-wave-expiration]')) {
      const left = Date.parse(clock.dataset.waveExpiration) - now;
      if (!Number.isFinite(left)) continue;
      clock.dataset.level = left < 14400000 ? 'critical' : left < 28800000 ? 'warning'
        : left < 43200000 ? 'caution' : 'safe';
      const text = left <= 0 ? copy('expired') : duration(Math.ceil(left / 1000));
      if (clock.textContent !== text) clock.textContent = text;
    }
  }
  function expiry(row) {
    if (!row.expires_at || !Number.isFinite(Date.parse(row.expires_at))) return '—';
    const hint = copy('remaining', {date:date(row.expires_at)});
    return `<span tabindex="0" data-wave-expiration="${escape(row.expires_at)}" data-popup-text="${escape(hint)}" aria-label="${escape(hint)}"></span>`;
  }
  function progress(row) {
    if (row.bytes == null || row.transferred_bytes == null) return '—';
    const ratio = row.bytes ? row.transferred_bytes / row.bytes :
      (row.objects > 0 && row.objects === row.transferred_objects ? 1 : 0);
    const text = new Intl.NumberFormat(locale(), {style:'percent', maximumFractionDigits:1})
      .format(ratio < 1 ? Math.min(.999, ratio) : 1);
    return `<progress value="${ratio}" max="1" aria-label="${escape(copy('progress'))}"></progress>${text}`;
  }
  function restore(row) {
    const label = copy('retention', {tier:row.restore_tier, hours:fmt(row.restore_days * 24)});
    if (!row.requested_at) return escape(label);
    const elapsed = row.completed_at
      ? duration(Math.max(0, Math.floor((Date.parse(row.completed_at) - Date.parse(row.requested_at)) / 1000)))
      : copy('active');
    return escape(label) + '<small>' + escape(elapsed) + '</small>';
  }
  function line(row) {
    const stale = row.statistics === 'STALE';
    const name = escape(row.name);
    const badge = stale ? `<small class="warning">${copy('previous')}</small>` : '';
    const dual = (done, total, format) => `${metric(done, format)} / ${metric(total, format)}`;
    return `<tr data-wave-status="${escape(row.status)}">
      <td>${window.RaijinPriorityBadge?.wave(row)||''}<span class="sw-name" tabindex="0" data-popup-text="${name}">#${row.id}: ${name}</span> ${details(row)}${badge}</td>
      <td>${row.creation_configuration_id ? '#' + row.creation_configuration_id : '—'}</td>
      <td class="wave-status-cell">${escape(row.status)}</td>
      <td class="wave-progress-cell">${progress(row)}</td>
      <td>${dual(row.transferred_objects,row.objects,fmt)}</td>
      <td>${dual(row.transferred_bytes,row.bytes,bytes)}</td>
      <td class="${row.failed_objects > 0 ? 'sw-failed' : ''}">${metric(row.failed_objects)}</td>
      <td>${restore(row)}</td><td>${expiry(row)}</td>
      <td class="row">${waveActionButtons(row)}</td></tr>`;
  }
  const states = {STALE:'stale', UNAVAILABLE:'error', PENDING:'pending', HISTORICAL:'history'};
  function notice(panel) {
    const {rows, failed} = panel.sourceWavePage;
    const hints = new Set(rows.map(row => states[row.statistics]).filter(Boolean));
    const warning = panel.querySelector('.sw-notice');
    warning.textContent = failed ? copy('readFailed') : [...hints].map(key => copy(key)).join(' ');
    warning.hidden = !warning.textContent;
  }
  function render(panel) {
    const {rows} = panel.sourceWavePage;
    const restorePosition = window.raijinWavePosition?.(panel);
    const columns = ['wave','configuration','status','progress','files','volume','failures','restore','expiry'];
    const headings = columns.map(key => {
      const icon = key === 'status' ? '<span class="help status-help" tabindex="0">i</span>'
        : key === 'progress' ? help(copy('hint')) : '';
      return `<th scope="col">${copy(key)} ${icon}</th>`;
    });
    panel.innerHTML = '<p class="hint sw-notice" role="status"></p>' + (rows.length ?
      `<table class="sw-table"><thead><tr>${headings.join('')}<th scope="col" class="wave-actions-heading"
       aria-label="${escape(copy('actions'))}"></th></tr></thead><tbody>${rows.map(line).join('')}</tbody></table>`
      : copy('empty'));
    notice(panel);
    tick(panel);
    window.raijinDecorateWaveTable?.();
    restorePosition?.();
  }
  const fields = ['objects','bytes','transferred_objects','transferred_bytes','failed_objects','available','retry','copying'];
  function update(panel, key, heads) {
    const last = panel.sourceWavePage;
    const previous = new Map(last?.key === key ? last.rows.map(row => [row.id,row]) : []);
    const rows = heads.map(head => {
      const old = previous.get(head.id);
      if (head.statistics === 'HISTORICAL') return head;
      const valid = ['CURRENT','STALE'].includes(head.statistics) && Number.isFinite(Date.parse(head.observed_at))
        && fields.every(field => Number.isSafeInteger(head[field]) && head[field] >= 0)
        && head.transferred_objects <= head.objects && head.transferred_bytes <= head.bytes;
      if (valid) return head;
      const row = {...head, statistics:head.statistics === 'PENDING' ? 'PENDING' : 'UNAVAILABLE',
        is_transferring:false};
      const retain = old?.observed_at && old.created_at === head.created_at;
      for (const field of [...fields,'observed_at','requested_at','completed_at','work_seconds','expires_at'])
        row[field] = retain ? old[field] : null;
      if (retain) row.statistics = 'STALE';
      return row;
    });
    const page = {key,rows,failed:false};
    // These samples do not emit a domain event. Keep one refresh deadline
    // per visible page; new reads supersede it, including unchanged ones.
    refreshAt = Date.now() + (rows.some(row => row.statistics === 'PENDING') ? 15000 : 45000);
    if (JSON.stringify(last) === JSON.stringify(page) && panel.querySelector('.sw-notice')) return false;
    panel.sourceWavePage = page;
    render(panel);
    return true;
  }
  function failed(panel, key) {
    if (panel.sourceWavePage?.key !== key || !panel.querySelector('.sw-notice')) return;
    panel.sourceWavePage.failed = true;
    refreshAt = Date.now() + 60000;
    notice(panel);
  }
  document.addEventListener('raijin:language-changed', () => {
    const panel = document.querySelector('#waves');
    if (panel?.sourceWavePage && panel.querySelector('.sw-notice')) {
      // Keep the decorated action menus, including queued planned-wave actions.
      const actions = [...panel.querySelectorAll('tbody tr')].map(row => row.lastElementChild);
      render(panel);
      panel.querySelectorAll('tbody tr').forEach((row,i) => row.lastElementChild.replaceWith(actions[i]));
    }
  });
  let refreshAt = Infinity;
  setInterval(() => {
    const panel = document.querySelector('#view-migrations.active #waves');
    if (!panel?.sourceWavePage || document.hidden || !panel.querySelector('.sw-notice')) return;
    tick(panel);
    if (Date.now() < refreshAt || panel.wavePaging?.target || waveListRequestController ||
        !panel.sourceWavePage.rows.length || panel.querySelector('details[open]')) return;
    refreshAt = Date.now() + 60000;
    void loadWaves().catch(() => {}); // The loader marks the last good page.
  }, 1000);
  window.RaijinSourceWaves = {update, failed};
})();
