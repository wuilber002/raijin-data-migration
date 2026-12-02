/* Independent, scoped panel reads. A publication never needs the health-loader
   chain. Reads do not start jobs; failures retain the last visible result. */
(() => {
  const readers = new Set();
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''), window.raijinLocale?.() || 'pt-BR']);
  const create = ({path, target, render, after, prepare = data => data,
    fingerprint = data => data, visible = () => true, contextKey = context}) => {
    let active = null, rendered = null, failures = 0, retryAt = 0, failedContext = null, errorNote = null;
    const clearError = () => { errorNote?.remove(); errorNote = null; };
    const reset = () => { active?.controller.abort(); active = null; failures = 0; retryAt = 0; };
    const load = ({background = false} = {}) => {
      if (document.hidden || !visible()) return Promise.resolve(false);
      const key = contextKey();
      if (active?.key === key) return active.promise;
      if (active) reset();
      if (background && failedContext === key && Date.now() < retryAt) return Promise.resolve(false);
      const node = document.querySelector(target);
      if (!node) return Promise.resolve(false);
      if (rendered && rendered.key !== key) {
        node.textContent = window.raijinLocale?.() === 'en-US' ? 'Preparing information…' : 'Preparando informações…';
        rendered = null;
      }
      const request = {key, controller: new AbortController(), promise: null};
      active = request;
      request.promise = (async () => {
        try {
          const response = await api(path, {signal: request.controller.signal});
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          const data = await prepare(response, {signal: request.controller.signal});
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          const signature = JSON.stringify([key, fingerprint(data)]);
          clearError();
          // No-op responses preserve focus, open menus, detail nodes and scroll.
          if (rendered?.node !== node || rendered.signature !== signature) {
            const details = new Map([...node.querySelectorAll('details[data-task-id]')]
              .map(item => [item.dataset.taskId, item.open]));
            render(data);
            for (const item of node.querySelectorAll('details[data-task-id]'))
              if (details.has(item.dataset.taskId)) item.open = details.get(item.dataset.taskId);
            rendered = {node, signature, key};
          }
          failures = 0; retryAt = 0; failedContext = null;
          await after?.(data);
          return true;
        } catch (error) {
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          failures += 1; failedContext = key;
          retryAt = Date.now() + Math.min(300000, 5000 * 2 ** Math.min(failures - 1, 6));
          if (!errorNote?.isConnected) {
            errorNote = document.createElement('p'); errorNote.className = 'warning';
            errorNote.dataset.panelReadError = target; errorNote.setAttribute('role', 'status'); node.before(errorNote);
          }
          errorNote.textContent = window.raijinLocale?.() === 'en-US'
            ? `Update unavailable; previous data retained. ${error.message}`
            : `Atualização indisponível; dados anteriores preservados. ${error.message}`;
          return false;
        } finally { if (active === request) active = null; }
      })();
      return request.promise;
    };
    const scopeChanged = () => {
      if ((active && active.key !== contextKey()) || (failedContext && failedContext !== contextKey())) reset();
      if (failedContext && failedContext !== contextKey()) clearError();
      if (rendered && rendered.key !== contextKey()) {
        rendered.node.textContent = window.raijinLocale?.() === 'en-US' ? 'Preparing information…' : 'Preparando informações…';
        rendered = null;
      }
    };
    const reader = {load, reset, scopeChanged}; readers.add(reader); return reader;
  };
  document.addEventListener('raijin:project-changed', () => {
    for (const reader of readers) reader.scopeChanged();
  });
  document.addEventListener('visibilitychange', () => { if (document.hidden) for (const reader of readers) reader.reset(); });
  window.RaijinPanelReads = {create};
})();
