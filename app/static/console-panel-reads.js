/* Independent, scoped panel reads. A publication never needs the health-loader
   chain. Reads do not start jobs; failures retain the last visible result. */
(() => {
  const readers = new Set();
  const context = () => JSON.stringify([String(window.raijinSelectedProjectId || ''), window.raijinLocale?.() || 'pt-BR']);
  const create = ({path, target, render, after, prepare = data => data,
    fingerprint = data => data, visible = () => true, contextKey = context, onError, timeoutMs = 0}) => {
    if (!Number.isSafeInteger(timeoutMs) || timeoutMs < 0 || timeoutMs > 90000)
      throw new TypeError('Invalid panel request deadline');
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
        let timer = null, rejectAbort = null;
        try {
          // Settle even if a transport/cache ignores AbortSignal. A response
          // that arrives after a close/navigation must not retain UI ownership.
          const interrupted = new Promise((_resolve, reject) => {
            rejectAbort = () => reject(request.timeoutError || new DOMException('Read cancelled', 'AbortError'));
            request.controller.signal.addEventListener('abort', rejectAbort, {once: true});
          });
          if (timeoutMs) timer = window.setTimeout(() => {
            request.timeoutError = new Error(window.raijinLocale?.() === 'en-US'
              ? 'The request timed out. Try again.' : 'A consulta excedeu o prazo. Tente novamente.');
            request.controller.abort();
          }, timeoutMs);
          const response = await Promise.race([
            api(typeof path === 'function' ? path() : path, {signal: request.controller.signal}), interrupted,
          ]);
          window.clearTimeout(timer); timer = null;
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          const data = await prepare(response, {signal: request.controller.signal});
          if (request.controller.signal.aborted || contextKey() !== key || active !== request || !visible()) return false;
          const signature = JSON.stringify([key, fingerprint(data)]);
          clearError();
          // No-op responses preserve focus, open menus, detail nodes and scroll.
          if (rendered?.node !== node || rendered.signature !== signature) {
            const focused = node.contains(document.activeElement) ? document.activeElement : null;
            const identity = focused ? ['id','data-cancel-discovery-job','data-active-task','data-active-discovery',
              'data-task-id','data-wave-id','data-source-id','onclick','data-help','name','aria-label']
              .filter(name => focused.hasAttribute(name)).map(name => [name, focused.getAttribute(name)]) : [];
            const taskSummary = focused?.tagName === 'SUMMARY' ? focused.closest('details')?.dataset.taskId : null;
            const detailSummary = focused?.tagName === 'SUMMARY' ? focused.closest('details')?.id : null;
            const scrollers = [...node.querySelectorAll('.table-wrap,.queue-table-wrap,.discovery-queue-table-wrap,[data-preserve-scroll]')]
              .map(item => [item.scrollLeft, item.scrollTop]);
            const detailKey = item => item.dataset.taskId ? 'task:'+item.dataset.taskId : 'id:'+item.id;
            const details = new Map([...node.querySelectorAll('details[data-task-id],details[id]')]
              .map(item => [detailKey(item), item.open]));
            render(data);
            for (const item of node.querySelectorAll('details[data-task-id],details[id]'))
              if (details.has(detailKey(item))) item.open = details.get(detailKey(item));
            [...node.querySelectorAll('.table-wrap,.queue-table-wrap,.discovery-queue-table-wrap,[data-preserve-scroll]')].forEach((item,index) => {
              if (scrollers[index]) [item.scrollLeft,item.scrollTop] = scrollers[index];
            });
            if (focused && (identity.length || taskSummary || detailSummary)) {
              [...node.querySelectorAll(focused.tagName)].find(item => identity.every(([name,value]) => item.getAttribute(name) === value)
                && (!taskSummary || item.closest('details')?.dataset.taskId === taskSummary)
                && (!detailSummary || item.closest('details')?.id === detailSummary))?.focus({preventScroll:true});
            }
            rendered = {node, signature, key};
          }
          failures = 0; retryAt = 0; failedContext = null;
          await after?.(data);
          return true;
        } catch (error) {
          if ((request.controller.signal.aborted && !request.timeoutError) || contextKey() !== key || active !== request || !visible()) return false;
          failures += 1; failedContext = key;
          retryAt = Date.now() + Math.min(300000, 5000 * 2 ** Math.min(failures - 1, 6));
          if (!errorNote?.isConnected) {
            errorNote = document.createElement('p'); errorNote.className = 'warning';
            errorNote.dataset.panelReadError = target; errorNote.setAttribute('role', 'status'); node.before(errorNote);
          }
          errorNote.textContent = window.raijinLocale?.() === 'en-US'
            ? `Update unavailable; previous data retained. ${error.message}`
            : `Atualização indisponível; dados anteriores preservados. ${error.message}`;
          onError?.(error);
          return false;
        } finally {
          window.clearTimeout(timer);
          if (rejectAbort) request.controller.signal.removeEventListener('abort', rejectAbort);
          if (active === request) active = null;
        }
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
