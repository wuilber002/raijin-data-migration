/* Present only metadata supplied by the current read. Never fetch on hover. */
(() => {
  const bindings = new WeakMap();
  const defaults = {
    "computed": "Consolidated at {{date}}",
    "observed": "Observed at {{date}}",
    "unknown": "Calculation time unavailable",
    "version": "Version {{version}}",
    "failed": "Update failed; last published data retained.",
    "stale": "Outdated data; previous version retained.",
    "preparing": "Data is being prepared.",
    "unavailable": "Update unavailable; previous data retained.",
    "scoped": "{{scope}}: {{message}}",
    "operations": "Operations",
    "host": "Host status generated at {{date}}",
    "hostStale": "Host status is stale. Last generated at {{date}}.",
    "saved-evidence": "Saved evidence",
    "restore-diagnosis": "Restore diagnosis",
    "transfer-failures": "Transfer failures",
    "project-summary": "Project summary",
    "project-catalog": "Project list",
    "project-waves": "Project waves",
    "source-summary": "Source summary",
    "source-catalog": "Source list",
    "console-security": "Console security",
  };
  const translate = (key, values = {}) => {
    const full = 'freshness.' + key, translated = window.t?.(full, values);
    if (translated && translated !== full) return translated;
    const template=Object.hasOwn(defaults,key)?defaults[key]:String(key);
    return template.replace(/{{(\w+)}}/g, (_,name) => String(values[name] ?? ''));
  };
  const date = value => Number.isFinite(Date.parse(value))
    ? new Date(value).toLocaleString(window.raijinLocale()) : null;

  function describe(model, scope) {
    const stamp = date(model.computed_at);
    const failed = model.reason_codes?.includes('PANEL_BUILD_ERROR');
    const state = model.availability;
    const healthy = state === 'AVAILABLE' && Boolean(stamp) && !failed;
    const observed = date(model.sampled_at);
    const details = [
      observed && translate('observed', {date: observed}),
      stamp ? translate('computed', {date: stamp}) : translate('unknown'),
      model.version != null && translate('version', {version: model.version}),
    ].filter(Boolean).join(' · ');
    const warning = failed ? 'failed' : state === 'STALE' ? 'stale'
      : ['WAITING', 'PREPARING', 'PENDING', 'BUILDING'].includes(state) ? 'preparing'
      : state === 'AVAILABLE' ? null : 'unavailable';
    const message = [warning && translate(warning), details].filter(Boolean).join(' ');
    return {healthy, text: scope ? translate('scoped', {scope: translate(scope), message}) : message};
  }

  function present(node, healthy, text) {
    node.dataset.freshness = '';
    node.classList.toggle('help', Boolean(healthy));
    node.classList.toggle('warning', !healthy);
    if (healthy) {
      node.tabIndex = 0;
      node.setAttribute('role', 'img');
      node.dataset.livePopup = '';
      node.setAttribute('aria-label', text);
      if (node.dataset.popupText !== text) node.dataset.popupText = text;
      if (node.textContent !== 'i') node.textContent = 'i';
    } else {
      for (const attr of ['tabindex','aria-label','data-popup-text','data-live-popup']) node.removeAttribute(attr);
      node.setAttribute('role', 'status');
      if (node.textContent !== text) node.textContent = text;
    }
  }

  function update(node, model, scope) {
    const refresh = () => {
      const {healthy, text} = describe(model, scope);
      present(node, healthy, text);
    };
    window.raijinExplicitLocale?.(node);
    bindings.set(node, refresh);
    refresh();
  }

  // A project or source heading can own several independent publication times.
  function group(heading) {
    if (!heading) return;
    const points = [...heading.querySelectorAll('.projection-read-info.help')];
    const existing = heading.querySelector('.help[data-grouped-freshness],.help[data-help]:not([data-rich-help],[data-popup-text])');
    const owner = existing || points[0];
    if (!owner) return;
    const lines = existing ? [existing.dataset.help] : [];
    for (const point of points) {
      point.hidden = point !== owner;
      lines.push(point.getAttribute('aria-label'));
    }
    if (!points.length) {
      if (owner.hasAttribute('data-grouped-freshness')) {
        delete owner.dataset.popupText;
        delete owner.dataset.livePopup;
        delete owner.dataset.groupedFreshness;
      }
      return;
    }
    if (existing) existing.dataset.groupedFreshness = '';
    owner.dataset.livePopup = '';
    const text = lines.join('\n\n');
    if (owner.dataset.popupText !== text) owner.dataset.popupText = text;
  }
  function refreshAll() {
    document.querySelectorAll('[data-freshness]').forEach(node => bindings.get(node)?.());
    document.querySelectorAll('h2').forEach(heading => {
      if (heading.querySelector('.projection-read-info')) group(heading);
    });
  }
  document.addEventListener('raijin:language-changed', refreshAll);
  window.raijinI18nReady?.then(refreshAll, () => {});
  window.RaijinFreshness = Object.freeze({update, present, group});
})();
