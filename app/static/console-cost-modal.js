/* Manual financial views keep their opened version. Publications offer an
   explicit refresh; they never start estimates, toast loops or catalog reads. */
(() => {
  let active = null, selected = null, last = null, failure = null, newer = false, uncertain = false;
  const modal = () => document.querySelector('#wave-cost-modal');
  const visible = () => modal() && !modal().classList.contains('hidden');
  const content = () => document.querySelector('#wave-cost-content');
  const english = () => window.raijinLocale?.() === 'en-US';
  const note = () => {
    let node = document.querySelector('#cost-read-info');
    if (!node) {
      node = document.createElement('p'); node.id = 'cost-read-info'; node.setAttribute('role', 'status');
      content().before(node);
    }
    return node;
  };
  const information = () => {
    if (!visible() || !selected) return;
    const node = note(), info = last?.path === selected.path ? last.data.read_model : null;
    const fragments = [];
    if (failure) fragments.push(english() ? 'Update unavailable.' : 'Atualização indisponível.', failure);
    else if (active) fragments.push(english() ? 'Loading estimate…' : 'Carregando estimativa…');
    else if (newer) fragments.push(english() ? 'A newer persisted version is available.' : 'Uma versão persistida mais recente está disponível.');
    else if (uncertain) fragments.push(english() ? 'The estimate may have changed since the last read. Refresh to check.' : 'A estimativa pode ter mudado desde a última leitura. Atualize para conferir.');
    if (info) {
      fragments.push(info.availability === 'STALE'
        ? (english() ? 'Outdated data; last published version retained.' : 'Dados desatualizados; última versão publicada preservada.')
        : (english() ? 'Persisted data.' : 'Dados persistidos.'));
      const stamp = Date.parse(info.computed_at);
      if (Number.isFinite(stamp)) fragments.push(`${english() ? 'Version' : 'Versão'} ${info.version} · ${new Date(stamp).toLocaleString(raijinLocale())} · ${duration(Math.max(0, Math.floor((Date.now()-stamp)/1000)))} ${english() ? 'ago' : 'atrás'}.`);
    }
    node.className = failure || newer || uncertain || info?.availability === 'STALE' ? 'warning' : 'hint';
    let message = node.querySelector('span');
    if (!message) { message = document.createElement('span'); node.append(message); }
    message.textContent = fragments.join(' ');
    let button = node.querySelector('button');
    if (!button) {
      button = document.createElement('button'); button.type = 'button'; button.className = 'secondary';
      button.style.marginInlineStart = '0.6rem'; button.onclick = () => load(selected); node.append(button);
    }
    button.textContent = english() ? 'Refresh estimate' : 'Atualizar estimativa'; button.disabled = Boolean(active);
    const more = content().querySelector('#source-cost-more');
    if (more) more.disabled = Boolean(active);
  };
  const cancel = () => { active?.controller.abort(); active = null; };
  const read = (path,signal) => window.RaijinPanelReads?.fetchLong
    ?window.RaijinPanelReads.fetchLong(path,{signal,managedRead:true,visible,visibilityTarget:modal()})
    :api(path,{signal,readTimeoutMs:0});
  const load = selection => {
    if (active?.path === selection.path) return active.promise;
    cancel(); selected = selection; failure = null; newer = false; uncertain = false;
    document.querySelector('#wave-cost-title').textContent = selection.title;
    if (last?.path !== selection.path) {
      last = null;
      content().textContent = english() ? 'Loading estimate…' : 'Carregando estimativa…';
    }
    if (!visible()) openModal('#wave-cost-modal');
    const request = {path: selection.path, controller: new AbortController(), promise: null};
    active = request; information();
    request.promise = (async () => {
      const done=window.RaijinPanelReads?.progress?.(content(),request.controller.signal)||(()=>{});
      try {
        const data = await read(selection.path,request.controller.signal);
        if (active !== request || request.controller.signal.aborted || !visible()) return false;
        const signature = JSON.stringify({...data, read_model: undefined});
        if (!last || signature !== last.signature) selection.render(data);
        last = {path: selection.path, data, signature};
        failure = null;
        return true;
      } catch (error) {
        if (active !== request || request.controller.signal.aborted || !visible()) return false;
        failure = String(error.message || (english() ? 'Try again later.' : 'Tente novamente mais tarde.'));
        if (!last) content().textContent = english() ? 'Estimate not available yet.' : 'Estimativa ainda indisponível.';
        return false;
      } finally {
        done();
        if (active === request) { active = null; information(); }
      }
    })();
    return request.promise;
  };
  const publication = change => {
    if (change.kind === 'RESYNC') {
      if (visible() && last && typeof change.generation !== 'string') { uncertain = true; information(); }
      if (visible() && last?.data.read_model?.generation && typeof change.generation === 'string' &&
          change.generation !== last.data.read_model.generation) { newer = true; information(); }
      return; // Keep the explicitly opened version; never issue a new GET.
    }
    if (change.family === 'source-cost') {
      const tooltip = document.querySelector('.source-cost-action');
      if (tooltip?.dataset.costSource === String(change.source_id)) tooltip.dataset.costLoaded = 'false';
    }
    const expected = change.family === 'wave-cost' ? `/api/waves/${change.wave_id}/cost-estimate`
      : change.family === 'source-cost' ? `/api/sources/${change.source_id}/cost-estimate` : null;
    const generationChanged = typeof change.generation === 'string' && change.generation.length > 0 &&
      typeof last?.data.read_model?.generation === 'string' && change.generation !== last.data.read_model.generation;
    if (!expected || !visible() || !last?.data.read_model || active ||
        new URL(selected?.path || '/', 'http://raijin.local').pathname !== expected ||
        (!generationChanged && Number(change.version) <= Number(last.data.read_model.version))) return;
    newer = true; information(); // Only one inline message, no HTTP request.
  };
  const moreSource = () => {
    const previous = last, selection = selected, paging = previous?.data.pagination;
    if (active || !visible() || !selection || !paging?.has_more || paging.next_wave_id == null) return;
    const url = new URL(selection.path, 'http://raijin.local');
    url.searchParams.set('after_wave_id', String(paging.next_wave_id));
    url.searchParams.set('expected_document', paging.document);
    const request = {path: selection.path, controller: new AbortController(), promise: null};
    active = request; failure = null; information();
    request.promise = (async () => {
      const done=window.RaijinPanelReads?.progress?.(content(),request.controller.signal)||(()=>{});
      try {
        const page = await read(url.pathname+url.search,request.controller.signal);
        if (active !== request || last !== previous || selected !== selection || !visible()) return false;
        const incoming = page.wave_estimates || [], prior = previous.data.wave_estimates || [];
        const header = data => JSON.stringify({...data, wave_estimates: undefined, pagination: undefined, read_model: undefined});
        if (page.pagination?.document !== paging.document || page.read_model?.version !== previous.data.read_model?.version ||
            page.read_model?.generation !== previous.data.read_model?.generation ||
            header(page) !== header(previous.data) ||
            !incoming.length || incoming.some((row, i) => !Number.isSafeInteger(row.wave_id) ||
              row.wave_id <= (i ? incoming[i-1].wave_id : prior.at(-1)?.wave_id || 0)))
          throw new Error(english() ? 'Inconsistent page. Refresh the estimate.' : 'Página inconsistente. Atualize a estimativa.');
        const combined = prior.concat(incoming);
        if ((!page.pagination.has_more && combined.length !== page.pagination.total) || combined.length > page.pagination.total)
          throw new Error(english() ? 'Incomplete persisted report.' : 'Relatório persistido incompleto.');
        selection.render(page, {append: true, loaded: combined.length});
        const data = {...page, wave_estimates: combined};
        last = {path: selection.path, data, signature: JSON.stringify({...data, read_model: undefined})};
        return true;
      } catch (error) {
        if (active === request && !request.controller.signal.aborted && visible()) failure = String(error.message || error);
        return false;
      } finally {
        done();
        if (active === request) { active = null; information(); }
      }
    })();
    return request.promise;
  };
  for (const name of ['raijin:project-changed', 'raijin:source-changed']) document.addEventListener(name, () => {
    cancel(); selected = null; last = null; failure = null; newer = false;
    document.querySelector('#cost-read-info')?.remove();
    if (visible()) closeModal('#wave-cost-modal');
  });
  new MutationObserver(() => { if (!visible()) cancel(); }).observe(modal(), {attributes: true, attributeFilter: ['class']});
  setInterval(information, 15_000); // Display age only, never a network poll.
  window.RaijinCostModal = {load, cancel, publication, moreSource};
})();
