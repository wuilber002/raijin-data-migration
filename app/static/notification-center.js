/* Read-only operational notifications backed by durable Event rows. */
(() => {
  const root = document.querySelector('#notification-center');
  if (!root) return;
  const list = root.querySelector('#notification-center-list');
  const more = root.querySelector('#notification-center-more');
  const severity = root.querySelector('#notification-center-severity');
  const period = root.querySelector('#notification-center-period');
  let cursor = null;
  let displayedPages = 0;
  let requestNumber = 0;
  let currentKey = null, active = null, signature = null, failures = 0, retryAt = 0, errorNote = null;
  const pageSize = 20;
  const copy = (key, fallback, values = {}) => {
    const id = 'notificationCenter.' + key, value = window.t?.(id, values);
    return value && value !== id ? value : fallback.replace(/{{(\w+)}}/g, (_, name) => values[name] ?? '');
  };
  const labels = {ERROR:()=>copy('error',"Erro"), WARNING:()=>copy('warning',"Aviso"), RESOLUTION:()=>copy('resolution',"Resolução"), INFO:()=>copy('info',"Informação")};
  let lastError = null;
  const errorText = error => {
    if (error?.code === 'INVALID_EVENT_PAGE') return copy('invalid','Página de notificações inválida.');
    if (error?.message === 'Invalid event severity') return copy('invalidSeverity','Categoria de evento inválida.');
    if (error?.message === 'Invalid event period or cursor') return copy('invalidPeriod','Período ou cursor de eventos inválido.');
    if (error?.name === 'TimeoutError' || error?.message === 'timeout')
      return copy('timeout','O tempo da solicitação se esgotou. Tente novamente.');
    if (Number.isInteger(error?.status)) return copy('http','Falha na solicitação (HTTP {{status}}).',{status:error.status});
    return copy('failed','Não foi possível concluir a solicitação. Tente novamente.');
  };
  const renderError = () => {
    if (!errorNote || lastError === null) return;
    const message = errorText(lastError);
    errorNote.textContent = displayedPages?copy('retained',"Notificações indisponíveis; dados anteriores preservados. {{message}}",{message}):copy('unavailable',"Notificações indisponíveis. {{message}}",{message});
  };
  const visible = () => !document.hidden && Boolean(document.querySelector('#view-dashboard.active'));
  const context = () => JSON.stringify([severity.value, period.value]);
  const clearError = () => { errorNote?.remove(); errorNote = null; lastError = null; };
  const resetContext = key => {
    active?.controller.abort(); active = null; requestNumber++;
    currentKey = key; cursor = null; displayedPages = 0; signature = null; failures = 0; retryAt = 0;
    list.innerHTML = `<p data-notification-placeholder="preparing">${copy('preparing',"Preparando notificações…")}</p>`;
    more.classList.add('hidden'); more.disabled = false; clearError();
  };

  function validPage(rows) {
    if (!Array.isArray(rows) || rows.length > pageSize) return false;
    const ids = new Set();
    const validId = id => Number.isSafeInteger(id) && id > 0;
    return rows.every(item => {
      if (!validId(item?.id) || ids.has(item.id) ||
          typeof item.created_at !== 'string' || !Number.isFinite(Date.parse(item.created_at)) ||
          typeof item.kind !== 'string' || typeof item.message !== 'string' ||
          (item.source_id != null && !validId(item.source_id)) ||
          (item.wave_id != null && !validId(item.wave_id))) return false;
      ids.add(item.id);
      return true;
    });
  }

  function eventRow(item) {
    const level = Object.hasOwn(labels, item.severity) ? item.severity : 'INFO';
    const source = item.source_name || (item.source_id ? `Source #${item.source_id}` : copy('platform',"Plataforma"));
    const sourceLink = item.source_id
      ? `<button type="button" class="secondary notification-center-source" data-source-id="${Number(item.source_id)}">${escape(source)}</button>`
      : `<span${item.source_name ? '' : ' data-notification-platform'}>${escape(source)}</span>`;
    const wave = item.wave_id
      ? `<button type="button" class="secondary notification-center-wave" data-wave-id="${Number(item.wave_id)}">${escape(item.wave_name || `Wave #${item.wave_id}`)}</button>`
      : '';
    const when = item.created_at ? new Date(item.created_at).toLocaleString(raijinLocale()) : '—';
    return `<article data-notification-id="${escape(item.id)}" class="notification-center-item notification-center-${level.toLowerCase()}"><div class="notification-center-heading"><span class="notification-center-level">${escape(labels[level]())}</span><time datetime="${escape(item.created_at)}">${escape(when)}</time><strong>${escape(item.kind)}</strong></div><p>${escape(item.message)}</p><div class="notification-center-context">${sourceLink}${wave}</div></article>`;
  }

  const localizeControls = () => {
    const tips = window.RaijinButtonTooltips;
    const refresh = root.querySelector('#notification-center-refresh');
    tips?.set(refresh, {title:refresh.textContent, description:copy('refreshHelp','Recarregar notificações da categoria e do período selecionados.')});
    tips?.set(more, {title:more.textContent, description:copy('moreHelp','Exibir eventos mais antigos sem substituir as notificações já exibidas.')});
  };
  function localizeLinks(item) {
    const source = item.querySelector('[data-source-id]');
    const wave = item.querySelector('[data-wave-id]');
    if (source) window.RaijinButtonTooltips?.set(source, {
      title:copy('openSource','Abrir source #{{id}}',{id:source.dataset.sourceId}),
      description:copy('openSourceHelp','Consultar esta source em Migrações.')
    });
    if (wave) window.RaijinButtonTooltips?.set(wave, {
      title:copy('openWave','Abrir wave #{{id}}',{id:wave.dataset.waveId}),
      description:copy('openWaveHelp','Consultar o relatório desta wave.')
    });
  }
  function eventPage(rows) {
    const template = document.createElement('template');
    template.innerHTML = rows.map(eventRow).join('');
    // The persisted message, event code and customer names are evidence, not UI keys.
    for (const item of template.content.children) {
      for (const node of item.querySelectorAll('strong,p,.notification-center-context > *'))
        window.raijinExplicitLocale?.(node);
      localizeLinks(item);
    }
    return template.content;
  }

  function load({append = false, background = false} = {}) {
    const key = context();
    if (currentKey !== key) resetContext(key);
    if (!visible() || (append && !cursor) || (background && (displayedPages > 1 || Date.now() < retryAt))) return Promise.resolve(false);
    const previousCursor = append ? {...cursor} : null;
    const readKey = JSON.stringify([key, previousCursor]);
    if (active?.key === readKey) { if(background)active.dirty=true;return active.promise; }
    // A background hint must not cancel a page explicitly requested by the operator.
    if (background && active?.append && active.context === key) return active.promise;
    active?.controller.abort();
    const request = ++requestNumber;
    const selectedSeverity = severity.value;
    const selectedPeriod = period.value;
    const params = new URLSearchParams({limit: String(pageSize), severity: selectedSeverity, since_hours: selectedPeriod});
    if (previousCursor) {
      params.set('before_id', String(previousCursor.id));
      params.set('before_at', previousCursor.created_at);
    }
    const state = {key: readKey, context:key, append, dirty:false, controller: new AbortController(), promise: null};
    active = state; more.disabled = true;
    state.promise = (async () => {
      let progressNote = null;
      const note = messageKey => {
        if (active !== state || state.controller.signal.aborted || context() !== key || !visible()) return;
        if (!progressNote) { progressNote=document.createElement('p');progressNote.className='hint';progressNote.setAttribute('role','status');list.before(progressNote); }
        progressNote.dataset.notificationProgress=messageKey; localizeProgress(progressNote);
      };
      const slow=setTimeout(()=>note('slow'),120000);
      const pending=setTimeout(()=>note('pending'),300000);
      try {
        const rows = await window.RaijinPanelReads.fetchLong(`/api/events?${params}`,
          {signal: state.controller.signal, priority: 2, managedRead: true, globalRead: true, visible});
        if (request !== requestNumber || state.controller.signal.aborted || context() !== key || !visible()) return false;
        if (!validPage(rows)) throw Object.assign(Error('Invalid event page'), {code:'INVALID_EVENT_PAGE'});
        const nextSignature = JSON.stringify([key, rows]);
        const focus = list.contains(document.activeElement) ? document.activeElement : null;
        const eventId = focus?.closest('[data-notification-id]')?.dataset.notificationId;
        const focusAttribute = focus?.hasAttribute('data-source-id') ? 'data-source-id' : 'data-wave-id';
        const focusValue = focus?.getAttribute(focusAttribute);
        const scroll = [list.scrollLeft, list.scrollTop];
        clearError();
        if (append) {
          const present = new Set([...list.querySelectorAll('[data-notification-id]')].map(node => node.dataset.notificationId));
          list.append(eventPage(rows.filter(item => !present.has(String(item.id)))));
          signature = null;
        } else if (displayedPages !== 1 || signature !== nextSignature) {
          if (rows.length) list.replaceChildren(eventPage(rows));
          else list.innerHTML = `<p class="hint" data-notification-placeholder="empty">${copy('empty',"Nenhuma notificação encontrada para os filtros selecionados.")}</p>`;
          signature = nextSignature;
        }
        [list.scrollLeft, list.scrollTop] = scroll;
        if (eventId && focusValue) [...list.querySelectorAll(`[${focusAttribute}]`)].find(node =>
          node.closest('[data-notification-id]')?.dataset.notificationId === eventId && node.getAttribute(focusAttribute) === focusValue)?.focus({preventScroll: true});
        const last = rows.at(-1);
        cursor = rows.length === pageSize && last ? {id: last.id, created_at: last.created_at} : null;
        if (previousCursor && cursor && cursor.id === previousCursor.id && cursor.created_at === previousCursor.created_at) cursor = null;
        displayedPages = append ? displayedPages+1 : 1;
        more.classList.toggle('hidden', !cursor); failures = 0; retryAt = 0;
        return true;
      } catch (error) {
        if (request !== requestNumber || state.controller.signal.aborted || context() !== key || !visible()) return false;
        failures++; retryAt = Date.now()+Math.min(300000, 5000*2**Math.min(failures-1, 6));
        if (!errorNote?.isConnected) {
          errorNote = document.createElement('p'); errorNote.className = 'warning';
          errorNote.dataset.notificationReadError = ''; errorNote.setAttribute('role', 'status'); list.before(errorNote);
        }
        lastError=error;renderError();
        return false;
      } finally {
        clearTimeout(slow);clearTimeout(pending);progressNote?.remove();
        if (active === state) {
          active = null; more.disabled = false;
          if(state.dirty&&!state.controller.signal.aborted&&visible()&&context()===key&&displayedPages<=1)
            queueMicrotask(()=>{void load({background:true})});
        }
      }
    })();
    return state.promise;
  }

  function localizeProgress(node) {
    node.textContent=node.dataset.notificationProgress==='slow'?copy('slow',"As notificações ainda estão sendo carregadas."):copy('pending',"As notificações continuam pendentes e serão exibidas quando disponíveis.");
  }
  const localize = () => {
    localizeControls();
    for(const item of list.querySelectorAll('[data-notification-id]')){
      const level=Object.keys(labels).find(value=>item.classList.contains('notification-center-'+value.toLowerCase()))||'INFO';
      item.querySelector('.notification-center-level').textContent=labels[level]();
      const time=item.querySelector('time');
      time.textContent=new Date(time.dateTime).toLocaleString(raijinLocale());
      const platform=item.querySelector('[data-notification-platform]');
      if(platform)platform.textContent=copy('platform',"Plataforma");
      localizeLinks(item);
    }
    for(const node of root.querySelectorAll('[data-notification-progress]'))localizeProgress(node);
    const placeholder=list.querySelector('[data-notification-placeholder]');
    if(placeholder)placeholder.textContent=placeholder.dataset.notificationPlaceholder==='empty'?copy('empty',"Nenhuma notificação encontrada para os filtros selecionados."):copy('preparing',"Preparando notificações…");
    renderError();
  };
  document.addEventListener('raijin:language-changed',localize);
  // The console loads button-tooltips.js after this script.
  const initialize = () => Promise.resolve(window.raijinI18nReady).then(localize);
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', initialize, {once:true});
  else initialize();

  severity.addEventListener('change', () => load());
  period.addEventListener('change', () => load());
  root.querySelector('#notification-center-refresh').addEventListener('click', () => load());
  more.addEventListener('click', () => load({append: true}));
  list.addEventListener('click', event => {
    const sourceButton = event.target.closest?.('[data-source-id]');
    if (sourceButton) {
      const sourceId = Number(sourceButton.dataset.sourceId);
      Promise.resolve().then(async () => {
        if (!sources.some(source => Number(source.id) === sourceId)) await loadSources({waitForSource:false});
        const source = sources.find(source => Number(source.id) === sourceId);
        const project = String(source?.migration_project_id || '');
        const projects = document.querySelector('#migration-project-select');
        if (project && projects && ![...projects.options].some(option => option.value === project))
          await window.raijinRefreshProjectCatalog?.();
        showView('migrations', {load: false});
        if (project && projects && projects.value !== project && [...projects.options].some(option => option.value === project)) {
          projects.value = project;
          projects.dispatchEvent(new Event('change', {bubbles:true}));
        }
        await refreshMigration();
        const select = document.querySelector('#source-select');
        if (!select || ![...select.options].some(option => Number(option.value) === sourceId)) {
          say(()=>copy('sourceMissing',"Source #{{id}} não está disponível no projeto atual.",{id:sourceId}), true, 'migrations');
          return;
        }
        select.value = String(sourceId);
        return selectSource();
      }).catch(error => say(()=>copy('sourceError',"Abrir source: {{message}}",{message:errorText(error)}), true, 'migrations'));
      return;
    }
    const button = event.target.closest?.('[data-wave-id]');
    if (!button) return;
    report(Number(button.dataset.waveId)).catch(error => say(()=>copy('waveError',"Relatório da wave: {{message}}",{message:errorText(error)}), true, 'migrations'));
  });
  const cancelHiddenRead = () => {
    if (visible() || !active) return;
    active.controller.abort();
    active = null;
    requestNumber++;
    more.disabled = false;
  };
  document.addEventListener('visibilitychange', cancelHiddenRead);
  document.addEventListener('raijin:view-changed', cancelHiddenRead);
  window.raijinRefreshNotificationCenter = options => {
    if (displayedPages <= 1 || currentKey !== context()) return load(options);
    return Promise.resolve(false);
  };
})();
