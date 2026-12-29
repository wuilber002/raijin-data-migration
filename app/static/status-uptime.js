/* Present bounded host-prepared clocks; never poll or inspect per process. */
(() => {
  const order = ['raikou_shin_worker','raikou_sei_worker','raikou_ko_worker','raikou_kai_worker',
    'raikou_kei_worker','transfer_worker','postgres_container','app_container','migration_systemd',
    'postgres_backup_timer','platform_status_timer'];
  const brands = ['Raikō::Shin','Raikō::Sei','Raikō::Kō','Raikō::Kai','Raikō::Kei','Raiju','PostgreSQL'];
  const keys = {app_container:'web',migration_systemd:'runtime',postgres_backup_timer:'backupTimer',
    platform_status_timer:'statusTimer'};
  const cache = new Map();
  let target = null, boot = null, apiObservation = null, blockedApiObservation = null;
  const tick = () => performance.now();
  const copy = (key, values) => window.t('uptime.'+key, values);
  const label = id => brands[order.indexOf(id)] || copy(keys[id]);
  const numeric = n => typeof n === 'number' && Number.isSafeInteger(n) && n >= 0;
  const format = seconds => {
    if (typeof seconds !== 'number' || !Number.isFinite(seconds) || seconds < 0 ||
        seconds > Number.MAX_SAFE_INTEGER) return null;
    let rest = Math.floor(seconds), begun = false;
    return [[31536000,'y'],[86400,'d'],[3600,'h'],[60,'m'],[1,'s']].flatMap(([unit,suffix]) => {
      const value = Math.floor(rest/unit); rest %= unit;
      begun ||= value > 0 || suffix === 's';
      return begun ? [value+suffix] : [];
    }).join(' ');
  };
  const value = (row, at) => {
    if (!numeric(row?.base)) return null;
    const extra = row.state === 'running' && !row.stale ?
      Math.max(0, Math.min(at,row.expires)-row.received) : 0;
    return row.base+Math.floor(extra/1000);
  };
  const freeze = (row, at) => row && ({...row,base:value(row,at),received:at,expires:at,stale:true});
  const put = (item, observation, age, validFor, stale, at) => {
    if (!order.includes(item?.id) || !['running','stopped','unknown'].includes(item.state)) return;
    const previous = cache.get(item.id);
    const identity = item.instance && item.basis+':'+item.instance;
    if (item.state === 'unknown' && previous) {
      cache.set(item.id,freeze(previous,at)); return;
    }
    if (stale && previous && identity && identity === previous.identity) {
      cache.set(item.id,freeze(previous,at)); return;
    }
    if (previous?.observation === observation && previous.identity === identity &&
        previous.state === item.state) {
      if (stale && !previous.stale) cache.set(item.id,freeze(previous,at));
      return;
    }
    let base = numeric(item.seconds) ? item.seconds+(stale?0:age) : null;
    if (identity && previous?.identity === identity && item.state === 'running' && !stale)
      base = Math.max(base??0,value(previous,at)??0);
    cache.set(item.id,{...item,identity,observation,base,stale,received:at,
      expires:at+Math.max(0,validFor-age)*1000});
  };
  const paint = () => {
    if (!target?.isConnected || document.hidden) return;
    const dashboard = document.querySelector('#view-dashboard');
    if (dashboard && !dashboard.classList.contains('active')) return;
    const at = tick();
    for (const id of order) {
      const node = target.querySelector('[data-process-uptime="'+id+'"]');
      if (!node) continue;
      let row = cache.get(id);
      if (row && !row.stale && row.state === 'running' && at >= row.expires) {
        row = freeze(row,at); cache.set(id,row);
      }
      const seconds = value(row,at);
      const shown = row?.state === 'stopped' ? copy('stopped') : format(seconds);
      const state = row?.stale ? copy('stale') : shown || copy('awaiting');
      node.querySelector('.status-uptime-label').textContent = label(id);
      const duration = node.querySelector('.status-uptime-time');
      if (shown != null) {
        if (duration.textContent !== shown) duration.textContent = shown;
      } else if (!duration.firstElementChild) {
        const spinner = document.createElement('span');
        spinner.className = 'status-uptime-loading'; spinner.setAttribute('aria-hidden','true');
        duration.replaceChildren(spinner);
      }
      node.dataset.uptimeStale = String(Boolean(row?.stale));
      node.dataset.uptimeState = row?.state || 'unknown';
      node.setAttribute('aria-label',label(id)+': '+(shown||state)+(row?.stale?' · '+state:''));
      node.dataset.popupText = [
        label(id)+': '+(shown||state), row?.stale && copy('staleHelp'),
        row?.basis === 'unit' && copy('unitHelp'),
        row?.basis === 'container' && copy('containerHelp'),
        row?.basis === 'postgres' && copy('postgresHelp'),
        row?.basis === 'api' && copy('apiHelp'),
        row?.started_at && copy('started',{time:new Date(row.started_at).toLocaleString(window.raijinLocale())})
      ].filter(Boolean).join('\n');
    }
  };
  const mount = (card, web, platform) => {
    if (!card) return;
    const at = tick(), host = platform?.process_uptimes;
    if (host?.boot_id && boot && host.boot_id !== boot) {
      blockedApiObservation = apiObservation; cache.clear();
    }
    if (host?.boot_id) boot = host.boot_id;
    const good = host?.protocol === 1 && Array.isArray(host.items) && host.items.length <= order.length &&
      numeric(host.age_seconds) && numeric(host.valid_for_seconds);
    if (good) {
      const stale = Boolean(host.stale || platform.available === false ||
        host.age_seconds > host.valid_for_seconds);
      const seen = new Set();
      for (const row of host.items) {
        seen.add(row.id);
        const prior = cache.get(row.id);
        if (row.id === 'app_container' && prior?.basis === 'api') {
          const apiAt = Date.parse(prior.sampled_at), hostAt = Date.parse(host.observed_at);
          const newerStart = Date.parse(row.started_at) > Date.parse(prior.started_at);
          const newerStop = row.state === 'stopped' && (!Number.isFinite(apiAt) || hostAt >= apiAt);
          if (stale || (!newerStart && !newerStop)) continue;
          blockedApiObservation = apiObservation;
        }
        put(row,host.observed_at,host.age_seconds,host.valid_for_seconds,stale,at);
      }
      for (const id of order) if (!seen.has(id) && cache.has(id) && cache.get(id).basis !== 'api')
        cache.set(id,freeze(cache.get(id),at));
    } else for (const id of order) if (cache.has(id) && cache.get(id).basis !== 'api')
      cache.set(id,freeze(cache.get(id),at));
    // The live API clock catches an application restart even within one container.
    if (numeric(web?.seconds) && typeof web.started_at === 'string' &&
        Number.isFinite(Date.parse(web.started_at))) {
      const observation = web.started_at+':'+web.seconds+':'+(web.observed_at||'');
      if (observation !== blockedApiObservation && cache.get('app_container')?.observation !== observation) {
        put({id:'app_container',state:'running',seconds:web.seconds,started_at:web.started_at,
          basis:'api',instance:web.started_at,sampled_at:web.observed_at},observation,0,180,false,at);
        apiObservation = observation;
      }
    }
    target = card;
    const list = document.createElement('div');
    list.className = 'status-uptime-list'; list.setAttribute('role','list');
    for (const id of order) {
      const node = document.createElement('div');
      node.className = 'status-uptime-row'; node.dataset.processUptime = id;
      node.setAttribute('role','listitem'); node.tabIndex = 0;
      const name = document.createElement('span'); name.className = 'status-uptime-label';
      const separator = document.createElement('span'); separator.className = 'status-uptime-separator';
      separator.textContent = '|'; separator.setAttribute('aria-hidden','true');
      const clock = document.createElement('span'); clock.className = 'status-uptime-time';
      node.append(name,separator,clock); list.append(node);
    }
    const holder = card.querySelector('.platform-health-value');
    holder.classList.add('status-uptime-value'); holder.replaceChildren(list);
    paint();
  };
  setInterval(paint,1000);
  document.addEventListener('visibilitychange',paint);
  window.RaijinUptime = {format,mount};
})();
