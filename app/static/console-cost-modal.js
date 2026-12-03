/* Manual financial views keep their opened version. Publications offer an
   explicit refresh; they never start estimates, toast loops or catalog reads. */
(() => {
  let active = null, selected = null, last = null, failure = null, newer = false;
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
    if (info) {
      fragments.push(info.availability === 'STALE'
        ? (english() ? 'Outdated data; last published version retained.' : 'Dados desatualizados; última versão publicada preservada.')
        : (english() ? 'Persisted data.' : 'Dados persistidos.'));
      const stamp = Date.parse(info.computed_at);
      if (Number.isFinite(stamp)) fragments.push(`${english() ? 'Version' : 'Versão'} ${info.version} · ${new Date(stamp).toLocaleString(raijinLocale())} · ${duration(Math.max(0, Math.floor((Date.now()-stamp)/1000)))} ${english() ? 'ago' : 'atrás'}.`);
    }
    node.className = failure || newer || info?.availability === 'STALE' ? 'warning' : 'hint';
    let message = node.querySelector('span');
    if (!message) { message = document.createElement('span'); node.append(message); }
    message.textContent = fragments.join(' ');
    let button = node.querySelector('button');
    if (!button) {
      button = document.createElement('button'); button.type = 'button'; button.className = 'secondary';
      button.style.marginInlineStart = '0.6rem'; button.onclick = () => load(selected); node.append(button);
    }
    button.textContent = english() ? 'Refresh estimate' : 'Atualizar estimativa'; button.disabled = Boolean(active);
  };
  const cancel = () => { active?.controller.abort(); active = null; };
  const load = selection => {
    if (active?.path === selection.path) return active.promise;
    cancel(); selected = selection; failure = null; newer = false;
    document.querySelector('#wave-cost-title').textContent = selection.title;
    if (last?.path !== selection.path) {
      last = null;
      content().textContent = english() ? 'Loading estimate…' : 'Carregando estimativa…';
    }
    if (!visible()) openModal('#wave-cost-modal');
    const request = {path: selection.path, controller: new AbortController(), promise: null};
    active = request; information();
    request.promise = (async () => {
      try {
        const data = await api(selection.path, {signal: request.controller.signal});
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
        if (active === request) { active = null; information(); }
      }
    })();
    return request.promise;
  };
  const publication = change => {
    if (change.family !== 'wave-cost' || !visible() || !last?.data.read_model || active ||
        selected?.path !== `/api/waves/${change.wave_id}/cost-estimate` ||
        Number(change.version) <= Number(last.data.read_model.version)) return;
    newer = true; information(); // Only one inline message, no HTTP request.
  };
  for (const name of ['raijin:project-changed', 'raijin:source-changed']) document.addEventListener(name, () => {
    cancel(); selected = null; last = null; failure = null; newer = false;
    document.querySelector('#cost-read-info')?.remove();
    if (visible()) closeModal('#wave-cost-modal');
  });
  new MutationObserver(() => { if (!visible()) cancel(); }).observe(modal(), {attributes: true, attributeFilter: ['class']});
  setInterval(information, 15_000); // Display age only, never a network poll.
  window.RaijinCostModal = {load, cancel, publication};
})();
