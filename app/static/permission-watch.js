/* Read-only monitoring. The initiating POST belongs to the caller and is
   never replayed, even after reconnect or a visibility change. */
window.watchPermissionRead = function({owner, current, path, receive, unavailable, stream = true}) {
  const modal = owner.closest('#project-aws-permissions-modal');
  let timer, channel, request, stopped = false;
  const valid = () => !stopped && owner.isConnected && current()
    && !modal?.classList.contains('hidden');
  function suspend() {
    clearTimeout(timer);
    channel?.close();
    channel = null;
    request?.abort();
    request = null;
  }
  function stop() {
    stopped = true;
    suspend();
    observer.disconnect();
    document.removeEventListener('visibilitychange', resume);
    document.removeEventListener('raijin:project-changed', stop);
  }
  function ready() {
    if (!valid()) stop();
    return !stopped && !document.hidden;
  }
  async function poll() {
    if (!ready() || request) return;
    const controller = request = new AbortController();
    try {
      const data = await RaijinPanelReads.fetchLong(path, {signal:controller.signal, visible:valid});
      if (request === controller && ready() && receive(data, false)) stop();
    } catch (error) {
      if (request !== controller || !ready()) return;
      unavailable(error);
      if ([401,403,404].includes(error.status)) stop();
    } finally {
      if (request === controller) {
        request = null;
        if (ready()) timer = setTimeout(poll, 5000);
      }
    }
  }
  function resume() {
    suspend();
    if (!ready()) return;
    if (!stream || !window.EventSource) return void poll();
    let source;
    try { source = channel = new EventSource(path + '/stream'); }
    catch { return void poll(); }
    const fallback = () => {
      if (source !== channel) return;
      source.close();
      channel = null;
      if (ready()) void poll();
    };
    source.onerror = fallback;
    source.addEventListener('unavailable', fallback);
    source.addEventListener('complete', fallback);
    source.addEventListener('probe', event => {
      if (source !== channel || !ready()) return;
      try { if (receive(JSON.parse(event.data), true)) stop(); }
      catch { fallback(); }
    });
  }
  const observer = new MutationObserver(() => { if (!valid()) stop(); });
  observer.observe(modal || document.body, {childList:true, subtree:true, attributes:true, attributeFilter:['class']});
  document.addEventListener('visibilitychange', resume);
  document.addEventListener('raijin:project-changed', stop);
  resume();
  return stop;
};
