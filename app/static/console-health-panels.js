/* One coordinator, independent reads. No panel awaits the catalog, another
   panel's network request, or the retired loadHealth wrapper chain. */
(() => {
  const locale = () => window.raijinLocale?.() || 'pt-BR';
  const visible = () => Boolean(document.querySelector('#view-dashboard.active, #view-queue.active'));
  const english = () => window.raijinLocale?.() === 'en-US';
  const text = (pt, en) => english() ? en : pt;
  const number = value => RaijinHostSignals.measure(value);
  const display = value => value == null ? '—' : fmt(value);
  const usageBand = value => value == null ? 'unknown' : value >= 90 ? 'critical' :
    value >= 70 ? 'high' : value >= 50 ? 'elevated' : 'normal';
  const painted = new Map();
  let globalOperations = null, platform = null, observation = null, backupPage = 1;
  let dailyTasks = null, dailyEvents = null;
  let planningExpiryTimer, rateExpiryTimer;
  // A busy period has one warm-up window. Polling and language changes must
  // never restart it, or a missing series could look like perpetual progress.
  let firstSampleUntil = null, startedAt;
  const initialReads = new Set();
  const errors = {operations: false, host: false, observability: false};
  const missingBackupConfirmed = RaijinHostSignals.backupTracker();
  const paint = (selector, key, render) => {
    const node = document.querySelector(selector);
    if (!node) return;
    const signature = JSON.stringify(key), previous = painted.get(selector);
    // A locale change can replace the cards with a preparation message
    // between the local translation and an identical operations response.
    if (previous?.node === node && previous.signature === signature && previous.first === node.firstElementChild) return;
    const focusables = () => [...node.querySelectorAll('button,a,input,select,textarea,summary,[tabindex]')];
    const focused = node.contains(document.activeElement) ? document.activeElement : null;
    const focusIndex = focused ? focusables().indexOf(focused) : -1;
    const focusId = focused?.id, focusAction = focused?.getAttribute('onclick'), focusHelp = focused?.dataset.help;
    const details = new Map([...node.querySelectorAll('details[id]')].map(item => [item.id, item.open]));
    const scrollers = [...node.querySelectorAll('.table-wrap,[data-preserve-scroll]')].map(item => [item.scrollLeft, item.scrollTop]);
    render(node);
    window.OperationalShell?.enhanceCards({root: node, observe: false});
    for (const item of node.querySelectorAll('details[id]')) if (details.has(item.id)) item.open = details.get(item.id);
    [...node.querySelectorAll('.table-wrap,[data-preserve-scroll]')].forEach((item, index) => {
      if (scrollers[index]) [item.scrollLeft, item.scrollTop] = scrollers[index];
    });
    if (focused) {
      const candidates = focusables();
      (candidates.find(item => (focusId && item.id === focusId) || (focusAction && item.getAttribute('onclick') === focusAction)
        || (focusHelp && item.dataset.help === focusHelp)) || candidates[focusIndex])?.focus({preventScroll: true});
    }
    painted.set(selector, {node, signature, first: node.firstElementChild});
  };
  // Measure the localized number together with its units. Reset before measuring
  // so a wider viewport can restore the preferred size. Batch layout reads.
  const fitMetrics = entries => {
    const cards = entries.filter(entry => entry.contentRect.width > 0).map(entry => entry.target);
    const lines = cards.flatMap(card => [...card.querySelectorAll('.activity-primary, .activity-secondary, .activity-title-label')]);
    for (const line of lines) line.style.removeProperty('font-size');
    const sizes = lines.map(line => {
      const title = line.classList.contains('activity-title-label');
      const heading = title ? line.parentElement : line.closest('.activity-metric').querySelector('.with-help');
      const row = line.closest('.rate-row');
      const available = row
        ? row.clientWidth - (row.querySelector('button')?.offsetWidth || 0) - parseFloat(getComputedStyle(row).columnGap || 0)
        : heading.clientWidth - (title ? heading.lastElementChild.offsetWidth + parseFloat(getComputedStyle(heading).columnGap) : 0);
      const width = line.getBoundingClientRect().width;
      return available > 0 && width > available ? Math.floor(parseFloat(getComputedStyle(line).fontSize) * available / width * 10) / 10 : null;
    });
    lines.forEach((line, index) => {
      if (sizes[index]) line.style.fontSize = sizes[index] + 'px';
    });
  };
  const metricObserver = new ResizeObserver(fitMetrics);
  const syncMultipart = (card, lane) => {
    const row = card.querySelector('.raiju-copiedBytes')?.parentElement;
    if (!row) return;
    const gauge = lane?.workers?.[card.dataset.sampleKey];
    let meter = row.querySelector('.raiju-meter');
    if (!gauge || !Number.isInteger(gauge.active) || !Number.isInteger(lane.maximum) ||
        lane.maximum < 1 || lane.maximum > 32 || gauge.active < 0 || gauge.active > lane.maximum ||
        ![gauge.part_bytes, gauge.inflight_bytes, lane.occupied, lane.limit].every(n=>Number.isSafeInteger(n)&&n>=0)) {
      meter?.remove();
      row.classList.remove('wide-volume');
      return;
    }
    if (!meter) {
      meter = document.createElement('span');
      meter.className = 'raiju-meter';
      meter.tabIndex = 0;
      meter.setAttribute('role', 'img');
      row.classList.toggle('wide-volume', row.textContent.trim().length > 8);
      row.append(meter);
    }
    const label = window.t('transferLane.multipartMeter', {
      active:gauge.active, max:lane.maximum, size:bytes(gauge.part_bytes),
      volume:bytes(gauge.inflight_bytes), used:lane.occupied, limit:lane.limit
    });
    meter.dataset.popupText = label;
    meter.setAttribute('aria-label', label);
    const state = gauge.active + '/' + lane.maximum;
    if (meter.dataset.state === state) return;
    meter.dataset.state = state;
    const bars = Array.from({length:lane.maximum}, (_,i) =>
      `<rect class="${i<gauge.active?'active':''}" x="${4*i}" width="2.8" height="10" rx=".8"/>`).join('');
    meter.innerHTML = `<svg viewBox="0 0 ${lane.maximum*4} 10" preserveAspectRatio="none" aria-hidden="true">${bars}</svg>${gauge.active}`;
  };
  // Measure only the mismatch with this browser's rendered roster. Each
  // attempt needs continuous fresh evidence, even across card repaints.
  const rosterGraceMs = 30000;
  let missingSince = new Map(), rosterTimer, rosterValidUntil = 0;
  const syncRates = () => {
    const data = globalOperations?.activity;
    const now = Date.now();
    const validUntil = Date.parse(data?.transfer_sample_valid_until);
    const fresh = validUntil > now;
    clearTimeout(rosterTimer);
    if (!fresh || now > rosterValidUntil) missingSince.clear();
    rosterValidUntil = validUntil;
    const visible = new Set();
    for (const card of document.querySelectorAll('.raiju-card.copying[data-sample-key]')) {
      visible.add(card.dataset.sampleKey);
      syncMultipart(card, fresh ? data.transfer_multipart : null);
      if (!data?.transfer_worker_rates) continue;
      const line = card.querySelector('.raiju-speed')?.parentElement;
      if (!line) continue;
      const rate = fresh ? data.transfer_worker_rates[card.dataset.sampleKey] : null;
      const value = Number.isFinite(rate) ? fmt(rate)+' Mbps' : '—';
      line.lastChild.textContent = value;
      line.classList.toggle('long-rate', value.length >= 13);
      line.setAttribute('aria-label', line.getAttribute('aria-label').split(':')[0]+': '+value);
    }
    const heading = document.querySelector('.raiju-progress .lane-raijus');
    if (!heading) { missingSince.clear(); return; }
    const observed = Object.entries(fresh ? data.transfer_observed_waves || {} : {});
    const conflict = fresh && data.transfer_health?.ownership > 0;
    const absent = observed.filter(([key]) => !visible.has(key));
    missingSince = new Map(absent.map(([key]) => [key, missingSince.get(key) ?? now]));
    const missing = absent.filter(([key]) => now - missingSince.get(key) >= rosterGraceMs);
    const pending = [...missingSince.values()].filter(start => now - start < rosterGraceMs);
    if (pending.length && !conflict)
      rosterTimer = setTimeout(syncRates, Math.min(...pending) + rosterGraceMs - now);
    const grid = heading.nextElementSibling;
    const sources = grid?.querySelector('.raiju-sources');
    const mismatch = missing.length > 0 || conflict;
    for (const node of [heading, sources]) {
      if (!node) continue;
      if (mismatch && !node.hidden) {
        node.dataset.reconciling = '1';
        node.hidden = true;
      } else if (!mismatch && node.dataset.reconciling) {
        delete node.dataset.reconciling;
        node.hidden = false;
      }
    }
    const panel = heading.parentElement;
    let notice = panel.querySelector('.raiju-observed');
    if (!mismatch) { notice?.remove(); return; }
    if (!notice) {
      notice = document.createElement('div');
      notice.setAttribute('role','status');
      heading.before(notice);
    }
    notice.className = 'raiju-observed' + (conflict ? ' conflict' : '');
    // Older frames only have a count; never label unrelated copies as unsafe.
    const ownershipKeys = new Set(data.transfer_health?.ownership_keys || []);
    const affected = conflict ? observed.filter(([key]) => ownershipKeys.has(key)) : missing;
    const files = affected.map(([key,wave]) => '#' + wave + ' · ' +
      fmt(data.transfer_worker_rates[key]) + ' Mbps').join(' | ');
    notice.textContent = t(conflict ? 'topAlerts.ownership' : 'topAlerts.syncingRoster',
      {n:fmt(conflict ? data.transfer_health.ownership : missing.length)}) + (files ? ' ' + files : '');
  };
  const activity = () => {
    syncRates();
    const data = globalOperations?.activity || {}, resources = platform?.available ? platform.resources || {} : {};
    const cpu = number(resources.cpu_percent), count = number(resources.cpu_count), memory = number(resources.memory_percent);
    const total = number(resources.memory_total_bytes), used = number(resources.memory_used_bytes);
    const limit = number(data.transfer_limit_mbps);
    const measuredAt = Date.parse(data.transfer_sample_at);
    const rate = Date.parse(data.transfer_sample_valid_until) <= Date.now() ? null : number(data.transfer_live_mbps);
    const measuring = rate == null && !errors.operations && firstSampleUntil > Date.now();
    const rateHelp = [window.t?.('transferHistory.rateHelp'), window.t?.('transferHistory.rateScope'),
      Number.isFinite(measuredAt) && window.t?.('transferHistory.sampledAt', {
        time: new Date(measuredAt).toLocaleString(locale()),
        age: fmt(Math.max(0, Math.floor((Date.now()-measuredAt)/1000))),
      }), rate == null && window.t?.(measuring ? 'activityMeasure.waiting' : 'transferHistory.noSample')].filter(Boolean).join('\n');
    const files = number(data.transferred_per_minute), hourly = number(data.transferred_per_hour);
    const restored = number(data.restore_available_total), requested = number(data.restore_requested_total);
    const estimate = data.transfer_planning_rate || {};
    const estimateSeconds = number(estimate.seconds_per_tb);
    const estimateRate = number(estimate.tb_per_hour);
    const estimateStale = estimate.status === 'STALE' || Date.parse(estimate.valid_until) <= Date.now();
    const estimateReady = estimate.status === 'AVAILABLE' && !estimateStale && estimateSeconds > 0 && estimateRate > 0;
    const translate = (key, values) => window.t?.(`queuePlanningRate.${key}`, values) || '';
    const minutes = estimateReady ? Math.max(1, Math.round(estimateSeconds / 60)) : 0;
    const planningValue = minutes >= 60 ? `${Math.floor(minutes / 60)}h ${String(minutes % 60).padStart(2, '0')}m` : `${minutes}m`;
    const planningRate = estimateReady && translate('rate', {
      rate: new Intl.NumberFormat(locale(), {maximumFractionDigits: 3}).format(estimateRate),
    });
    const sampled = Date.parse(estimate.sampled_at);
    const planningHelp = [
      translate('help'), estimateReady && Number.isFinite(sampled) && translate('sampled', {
        time: new Date(sampled).toLocaleString(locale()),
      }),
    ].filter(Boolean).join('\n');
    const percentFormat = new Intl.NumberFormat(locale(), {minimumFractionDigits: 1, maximumFractionDigits: 1});
    const percent = value => value == null ? '—' : percentFormat.format(value);
    const rows = [
      [text('CPU da VM', 'VM CPU'), percent(cpu), cpu == null ? '' : '%', cpu != null && count > 0 ? `${percentFormat.format(cpu*count/100)} ${text('de', 'of')} ${fmt(count)} vCPU` : '', text('Utilização média de CPU de toda a VM entre as coletas do timer de estado.', 'VM-wide CPU use between host timer samples.'), usageBand(cpu)],
      [text('Memória da VM', 'VM memory'), percent(memory), memory == null ? '' : '%', total == null ? '' : `${used == null ? '—' : bytes(used)} ${text('de', 'of')} ${bytes(total)}`, text('Memória efetivamente ocupada na VM.', 'Memory effectively used on the VM.'), usageBand(memory)],
      [translate('title'), estimateReady ? planningValue : '—', estimateReady ? '/TB' : '', planningRate || translate(estimateStale ? 'stale' : 'insufficient'), planningHelp],
      [t('queueRate.title'), display(rate), rate == null ? '' : 'Mbps', limit, rateHelp],
      [text('Arquivos transferidos', 'Transferred files'), display(files), files == null ? '' : '/min', hourly == null ? '' : `${fmt(hourly)} /h`, text('Ritmo de arquivos concluídos na janela recente.', 'File completion rate over the recent window.')],
      [text('Restores', 'Restores'), display(restored), '', requested == null ? '' : `${fmt(requested)} ${text('solicitados', 'requested')}`, text('Quantidade acumulada de objetos arquivados com restore disponível e de restores solicitados. Objetos STANDARD não entram neste indicador.', 'Cumulative available archived-object restores and requested restores. STANDARD objects are excluded.')],
    ];
    const kinds = ['cpu', 'memory', 'transfer-planning', 'transfer-live', 'transfer-files', 'restores'];
    const placeholders = kinds.map(kind => {
      const host = kind === 'cpu' || kind === 'memory';
      const source = host ? 'host' : 'operations';
      if (!(host ? platform : globalOperations) && initialReads.has(source) && !errors[source]) return 'loading';
      if (kind === 'transfer-live' && rate == null)
        return errors.operations ? 'unavailable' : measuring ? 'measuring' : 'missing';
      return null;
    });
    paint('#activity', [window.raijinLocale?.(), rows, placeholders], node => {
      metricObserver.disconnect();
      const bandwidth = t('queueRate.bandwidth', {limit: limit == null ? t('queueRate.unknown')
        : limit === 0 ? t('queueRate.unlimited') : `${fmt(limit)} Mbps`});
      const measurement = (index) => {
        const [, value, unit, secondary] = rows[index];
        const inline = kinds[index] === 'transfer-files';
        const placeholder = placeholders[index];
        const spinning = placeholder === 'loading' || placeholder === 'measuring';
        return `<b class="activity-primary">
            <span class="activity-primary-value${placeholder ? ' activity-placeholder' : ''}"${spinning ? ' role="status"' : ''}>${escape(placeholder ? t('activityMeasure.' + placeholder) : value)}</span>
            ${unit && !placeholder ? `<span class="activity-primary-unit">${escape(unit)}</span>` : ''}
            ${inline && secondary ? `<span class="activity-hourly">${escape(secondary)}</span>` : ''}
          </b>`;
      };
      node.innerHTML = rows.map(([title, , , secondary, help, band], index) => {
        if (index === 4) return '<div class="metric activity-metric" data-card-kind="activity" data-activity-metric="rate-hour"></div>';
        const combined = index === 3;
        if (combined) {
          help = [rows[4][4], help].join('\n');
        }
        const kind = combined ? 'current-rate' : kinds[index];
        return `<div class="metric activity-metric" data-card-kind="activity" data-activity-metric="${kind}"${band ? ` data-usage-band="${band}"` : ''}>
          <span class="with-help"><span class="activity-title-label"${combined ? ` tabindex="0" data-popup-text="${escape(bandwidth)}" aria-description="${escape(bandwidth)}"` : ''}>${escape(title)}</span><span class="help" id="activity-help-${kind}" tabindex="0" aria-label="${escape(help)}" data-help="${escape(help)}">i</span></span>
          ${combined ? [4,3].map(i => `<div class="rate-row" data-activity-metric="${kinds[i]}">${measurement(i)}</div>`).join('')
            : measurement(index) + `<small class="activity-secondary">${secondary && placeholders[index] !== 'loading' ? escape(secondary) : '&nbsp;'}</small>`}
        </div>`;
      }).join('');
      node.querySelectorAll('.activity-metric').forEach(card => metricObserver.observe(card));
      window.raijinEnhanceTransferHistory?.();
    });
  };
  const alerts = (refreshTicker = true) => {
    const data = globalOperations, rows = [];
    const frame = data?.activity;
    if (Date.parse(frame?.transfer_sample_valid_until) > Date.now()) {
      const health = frame.transfer_health;
      for (const key of ['ownership', 'blocked', 'stalled']) {
        const n = health?.[key];
        if (Number.isSafeInteger(n) && n > 0)
          rows.push(['transfer-'+key, 'bad', t('topAlerts.'+key, {n:fmt(n)})]);
      }
    }
    const missingBackup = missingBackupConfirmed(platform);
    const failed = number(data?.tasks?.ACTIONABLE_FAILED), stale = number(observation?.tasks?.stale_leases);
    const free = number(data?.disk?.free), risk = platform ? backupHeadroomAlert(platform) : null;
    if (failed > 0) rows.push(['actionable-failed', 'bad',
      t(failed === 1 ? 'ticker.failedOne' : 'ticker.failedMany', {n:fmt(failed)}) + ' ' + t('topAlerts.investigate')]);
    if (stale > 0) rows.push(['stale-leases', 'bad',
      t(stale === 1 ? 'ticker.expiredOne' : 'ticker.expiredMany', {n:fmt(stale)})]);
    if (risk) rows.push(['backup-headroom', risk.state === 'BLOCKED' ? 'bad' : 'warning', risk.message]);
    else if (free != null && free < 10*1024**3) rows.push(['low-disk', 'bad', t('ticker.disk',{free:bytes(free)})]);
    if (platform?.available === false || errors.host) rows.push(['platform-unavailable', 'bad', t('ticker.hostUnavailable')]);
    else if (platform?.available) {
      const inactive = Object.entries(platform.services || {}).filter(([name]) => RaijinHostSignals.service(platform, name) === false);
      if (inactive.length) rows.push(['inactive-services', 'bad', t('ticker.services',{services:inactive.map(([name]) => serviceLabel(name)).join(', ')})]);
      if (missingBackup)
        rows.push(['missing-backup', 'warning', t('topAlerts.missingBackup')]);
    }
    const signature = [locale(), rows];
    paint('#alerts', signature, () => window.renderTopAlerts(rows));
    if (refreshTicker) window.updateOperationalMessages?.(data, platform, observation);
  };
  const health = () => {
    const data = globalOperations || {};
    const {projects, sources, objects, bytes: inventory, disk, console_presence: presence} = data;
    const resources = platform?.available ? platform.resources : null;
    const uptime = platform?.raijin_uptime || data.raijin_uptime;
    paint('#health', [locale(), projects, sources, objects, inventory, disk?.free, presence, resources, uptime,
      platform?.process_uptimes,platform?.available], () => {
      renderPlatformHealthMetrics({...data,raijin_uptime:uptime}, resources, platform);
      if (presence) renderConsolePresence(presence);
      document.querySelector('#active-transfers')?.replaceChildren();
    });
  };
  const services = () => {
    const data = platform;
    if (!data) return;
    const {age_seconds, resources, postgres_backup_inventory, raijin_uptime, ...serviceData} = data;
    const workers = new Map(workerState(globalOperations, data).map(row => [row.service, row]));
    paint('#services', [locale(), serviceData, [...workers.values()]], node => {
      if (!data.available) {
        node.innerHTML = `<p class="warning">${text('Estado dos serviços indisponível', 'Service status unavailable')}: ${escape(data.message || text('aguardando primeira atualização', 'awaiting first update'))}</p>`;
        return;
      }
      const order = ['raikou_shin_worker', 'raikou_sei_worker', 'raikou_ko_worker', 'raikou_kai_worker', 'raikou_kei_worker', 'transfer_worker', 'postgres_container', 'app_container', 'postgres_backup_timer', 'platform_status_timer'];
      const cards = Object.entries(data.services || {}).sort(([left], [right]) => (order.indexOf(left) < 0 ? 999 : order.indexOf(left))-(order.indexOf(right) < 0 ? 999 : order.indexOf(right)))
        .map(([name]) => {
          const worker = workers.get(name);
          const observed = RaijinHostSignals.service(data, name);
          const health = observed === true ? 'good' : observed === false ? 'bad' : 'unknown';
          const status = window.t(observed === true ? 'statusService.active' :
            observed === false ? 'statusService.inactive' : 'statusService.unknown');
          const label = serviceLabel(name);
          const help = window.t('statusService.help', {status, detail: window.uiText?.(serviceHelp(name)) || serviceHelp(name)});
          const occupancy = worker ? `<div class="service-worker-occupancy"><b class="worker-primary-value">${display(worker.active)}</b><small class="worker-secondary">${text('Ocupados','Busy')}: ${display(worker.busy)} · ${text('Ociosos','Idle')}: ${display(worker.idle)}</small></div>` : '';
          return `<div class="service ${health}" role="group" aria-label="${escape(label)}: ${escape(status)}"><div class="service-status-heading"><span class="with-help">${escape(label)}<span class="help" tabindex="0" data-help="${escape(help)}">i</span></span>${raikouServiceTag(name)}</div>${occupancy}</div>`;
        }).join('');
      const backup = data.last_postgres_backup;
      const backupText = backup ? `${backup.storage === 'OCI' ? text('Último backup lógico verificado no OCI durante sua execução', 'Latest logical backup verified in OCI at execution time') : text('Último backup lógico local legado', 'Latest legacy local logical backup')}: <code>${new Date(backup.modified_at).toLocaleString(raijinLocale())}</code> (${bytes(backup.size_bytes)}).`
        : data.postgres_remote_backup_available === false ? text('Estado do backup remoto indisponível.', 'Remote backup status unavailable.') : Object.hasOwn(data, 'last_postgres_backup') ? text('Nenhum backup lógico encontrado ainda.', 'No logical backup found yet.') : text('Estado do backup indisponível.', 'Backup status unavailable.');
      node.innerHTML = `<h3>${text('Serviços da VM e workers', 'VM services and workers')}</h3><div class="service-grid service-grid-compact">${cards}</div><p class="hint">${backupText}</p>`;
      const stamp = document.createElement('span');
      const date = new Date(data.generated_at).toLocaleString(locale());
      RaijinFreshness.present(stamp, !data.stale, window.t(data.stale ? 'freshness.hostStale' : 'freshness.host', {date}));
      node.querySelector('h3').append(stamp);
      window.raijinCompactServiceLabels?.();
    });
    backups();
  };
  const backups = () => {
    const inventory = platform?.available ? platform.postgres_backup_inventory : null;
    const pagination = window.RaijinListPagination;
    const pages = pagination.pageCount(inventory?.items?.length || 0);
    backupPage = Math.min(backupPage, pages);
    paint('#status-backups', [locale(), inventory, backupPage], node => {
      const oldViewport = node.querySelector('#postgres-backup-list');
      if (oldViewport) pagination.get(oldViewport)?.destroy();
      node.innerHTML = postgresBackupInventoryMarkup(inventory, backupPage);
      node.querySelectorAll('[data-backup-name]').forEach(cell => window.raijinExplicitLocale?.(cell));
      const viewport = node.querySelector('#postgres-backup-list');
      if (!viewport) return;
      pagination.mount(viewport,{id:'postgres-backup',onRequest:number=>{
        backupPage=number;
        backups();
        document.querySelector('#postgres-backup-page')?.focus({preventScroll:true});
        const currentViewport = node.querySelector('#postgres-backup-list');
        if (currentViewport) currentViewport.scrollTop = 0;
        return false; // This synchronous adapter replaced the old viewport.
      }}).update({number:backupPage,pages});
    });
  };
  const refreshDerived = () => {
    activity(); health(); services(); alerts();
    const dashboard = document.querySelector('#view-dashboard');
    if (dashboard) window.OperationalShell?.enhanceCards({root: dashboard, observe:false});
  };
  const acceptOperations = data => {
    const prior = globalOperations?.activity;
    if (prior?.transfer_worker_rates && Date.parse(prior.transfer_sample_valid_until) >
        (Date.parse(data.activity?.transfer_sample_valid_until) || 0)) {
      data = {...data, activity:{...data.activity, ...frameFields(prior)}};
    }
    const busy = number(data.workers?.raiju?.busy) > 0;
    if (!busy || data.raijin_uptime?.started_at !== startedAt)
      firstSampleUntil = null;
    startedAt = data.raijin_uptime?.started_at;
    if (busy) {
      if (data.activity?.transfer_sample_at || number(data.activity?.transfer_live_mbps) != null)
        firstSampleUntil = 0;
      else firstSampleUntil ??= Date.now() + 60000;
    }
    globalOperations = data;
    errors.operations = false;
    clearTimeout(rateExpiryTimer);
    const rateRemaining = (firstSampleUntil || Date.parse(data.activity?.transfer_sample_valid_until)) - Date.now();
    if (rateRemaining > 0 && rateRemaining <= 2_147_483_647)
      rateExpiryTimer = setTimeout(() => {activity(); alerts(false);}, rateRemaining + 1);
    clearTimeout(planningExpiryTimer);
    const remaining = Date.parse(data.activity?.transfer_planning_rate?.valid_until) - Date.now();
    if (remaining > 0 && remaining <= 2_147_483_647)
      planningExpiryTimer = setTimeout(activity, remaining);
    refreshDerived();
  };
  const acceptObservation = data => { observation = data; errors.observability = false; alerts(); };
  const acceptHost = data => { platform = data; errors.host = false; refreshDerived(); };
  const failed = name => { errors[name] = true; if (name !== 'observability') activity(); alerts(); };
  const recovered = name => { if (errors[name]) { errors[name] = false; if (name !== 'observability') activity(); alerts(); } };
  const settle = loaders => Promise.allSettled(loaders.map(loader => Promise.resolve().then(loader)));
  const hostReader = RaijinPanelReads.create({path: '/api/platform/status', target: '#services', visible,
    asyncPreparation: true, coordinated: false,
    contextKey: () => 'global',
    fingerprint: ({age_seconds, ...data}) => [locale(), data],
    prepare: data => {
      if (typeof data.available !== 'boolean' || (data.available && (!data.services || typeof data.services !== 'object'
          || Array.isArray(data.services) || !Number.isFinite(Date.parse(data.generated_at)))))
        throw Error(text('Snapshot de serviços incompleto.', 'Incomplete service snapshot.'));
      return data;
    }, render: acceptHost, after: () => recovered('host'), onError: () => failed('host')});
  const queueVisible = () => Boolean(document.querySelector('#view-queue.active'));
  const frameFields = data => Object.fromEntries(['transfer_live_mbps','transfer_live_window_seconds',
    'transfer_sample_at','transfer_sample_valid_until','transfer_worker_rates','transfer_health',
    'transfer_multipart','transfer_observed_waves'].map(key=>[key,data[key]]));
  // Refresh only the indexed frame, not the inventory or the complete Queue.
  let readingFrame = false;
  const liveQueue = () => queueVisible() && !document.hidden &&
    document.querySelector('#activity-auto-refresh')?.checked;
  setInterval(async () => {
    if (!globalOperations || !liveQueue() || readingFrame) return;
    readingFrame = true;
    const controller = new AbortController();
    const timeout = setTimeout(()=>controller.abort(), 4500);
    try {
      const frame = await RaijinPanelReads.fetchLong('/api/transfer-throughput-history/current',
        {signal:controller.signal, visible:liveQueue, globalRead:true});
      if (!liveQueue() || !frame?.transfer_worker_rates ||
          Date.parse(frame.transfer_sample_valid_until) < Date.parse(globalOperations.activity?.transfer_sample_valid_until)) return;
      globalOperations = {...globalOperations, activity:{...globalOperations.activity,...frameFields(frame)}};
      if (frame.transfer_sample_at) firstSampleUntil = 0;
      clearTimeout(rateExpiryTimer);
      const remaining = Date.parse(frame.transfer_sample_valid_until)-Date.now();
      if (remaining > 0) rateExpiryTimer = setTimeout(() => {activity(); alerts(false);},remaining+1);
      activity();
      alerts(false);
    } catch { /* Keep the last frame only until its existing expiry. */ }
    finally { clearTimeout(timeout); readingFrame = false; }
  }, 5000);
  const presentTasks = rows => paint('#daily-queue', [window.raijinLocale?.(), rows], node => {
      node.innerHTML = `<h3>${text('Fila', 'Queue')}</h3><p>${rows.length ? rows.map(item => `#${item.id} · <span data-daily-literal>${escape(item.kind)}</span> · <b data-daily-literal>${escape(item.state)}</b>`).join('<br>') : text('Fila vazia.', 'Empty queue.')}</p>`;
      node.querySelectorAll('[data-daily-literal]').forEach(item => window.raijinExplicitLocale?.(item));
    });
  const presentEvents = rows => paint('#daily-events', [window.raijinLocale?.(), rows], node => {
      node.innerHTML = `<h3>${text('Últimas atividades', 'Recent activity')}</h3><p>${rows.length ? rows.map(item => `${item.created_at ? new Date(item.created_at).toLocaleString(raijinLocale()) : '—'} · <span data-daily-literal>${escape(item.kind)}</span> · <span data-daily-literal>${escape(item.message)}</span>`).join('<br>') : text('Nenhum evento registrado.', 'No recorded events.')}</p>`;
      node.querySelectorAll('[data-daily-literal]').forEach(item => window.raijinExplicitLocale?.(item));
    });
  const taskFeed = RaijinPanelReads.create({path: '/api/tasks?limit=8', target: '#daily-queue', visible: queueVisible,
    asyncPreparation: true, managedRead: true, globalRead: true, contextKey: () => 'global', priority: 2,
    fingerprint: rows => [locale(), rows],
    render: rows => { dailyTasks = rows; presentTasks(rows); }});
  const eventFeed = RaijinPanelReads.create({path: '/api/events?limit=8', target: '#daily-events', visible: queueVisible,
    asyncPreparation: true, managedRead: true, globalRead: true, contextKey: () => 'global', priority: 2,
    fingerprint: rows => [locale(), rows],
    render: rows => { dailyEvents = rows; presentEvents(rows); }});
  const refreshCore = options => {
    if (document.hidden || !visible()) return Promise.resolve([]);
    const read = async (name, load) => {
      initialReads.add(name);
      try { return await load(options); }
      finally { initialReads.delete(name); }
    };
    return settle([() => read('operations', window.raijinRefreshOperationsPanel), () => read('host', hostReader.load), () => window.raijinRefreshObservabilityPanel(options)]);
  };
  const refresh = options => {
    const work = [() => refreshCore(options)];
    if (!document.hidden && document.querySelector('#view-queue.active')) work.push(
      () => loadTransferQueuePanel(options), () => loadDeepAuditPanel(options), () => window.refreshActiveOperations(options), () => loadDiscoveryQueue(null, options));
    if (!document.hidden && document.querySelector('#view-dashboard.active')) work.push(() => window.raijinRefreshNotificationCenter?.(options));
    return settle(work);
  };
  setInterval(() => { if (!document.hidden && visible()) hostReader.load({background: true}); }, 30000);
  document.addEventListener('raijin:language-changed', () => {
    // The ticker may have newer data from its own independent reads.
    alerts(false);
    if (queueVisible()) activity();
    if (document.querySelector('#view-dashboard.active')) { health(); services(); }
    if (dailyTasks !== null) presentTasks(dailyTasks);
    if (dailyEvents !== null) presentEvents(dailyEvents);
  });
  window.RaijinHealthPanels = {acceptOperations, acceptObservation, failed, recovered, refresh, refreshCore, refreshView: refreshDerived, syncRates,
    refreshDaily: options => Promise.allSettled([taskFeed.load(options), eventFeed.load(options)]),
    refreshHost: options => hostReader.load(options)};
})();
