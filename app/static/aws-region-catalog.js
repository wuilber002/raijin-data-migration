(() => {
  'use strict';
  const path = '/api/aws-connections/region-catalog';
  let root, list, summary, notice, button, snapshot = null, busy = false, refreshPromise = null, sequence = 0;
  const element = (tag, text, cls) => {
    const node = document.createElement(tag);
    if (text !== undefined) node.textContent = text;
    if (cls) node.className = cls;
    return node;
  };
  function ensure() {
    if (root?.isConnected) return true;
    const anchor = document.querySelector('#aws-connections');
    if (!anchor) return false;
    root = element('section', undefined, 'aws-region-catalog');
    root.setAttribute('aria-labelledby', 'aws-region-catalog-title');
    const title = element('h3', 'Regiões'); title.id = 'aws-region-catalog-title';
    button = element('button', 'Consultar Regiões AWS', 'secondary'); button.type = 'button';
    button.addEventListener('click', refresh);
    summary = element('p', 'Catálogo ainda não consultado.', 'hint');
    list = element('ul', undefined, 'aws-region-list'); list.setAttribute('aria-label', 'Regiões consultadas');
    notice = element('p', '', 'aws-region-notice'); notice.setAttribute('role', 'status');
    root.append(title, element('p', 'As regiões definem o bucket de controle do restore e os endpoints privados, quando utilizados. A lista pública não comprova habilitação na conta ou disponibilidade do S3.', 'hint'),
      button, summary, list, notice);
    anchor.before(root);
    return true;
  }
  function stamp(value) {
    if (!value) return 'nunca';
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? 'data indisponível' : date.toLocaleString('pt-BR');
  }
  function render(value) {
    snapshot = value;
    const rows = Array.isArray(value.regions) ? value.regions : [];
    summary.textContent = `${rows.length} região(ões) · Última tentativa: ${stamp(value.last_attempt_at)} · Última consulta bem-sucedida: ${stamp(value.last_success_at)}`;
    list.replaceChildren(...rows.map(row => element('li', `${row.code} — ${row.name}`)));
    list.hidden = rows.length === 0;
    const errors = {TIMEOUT: 'tempo de resposta esgotado', NETWORK: 'falha de rede',
      ACCESS_DENIED: 'acesso à referência pública negado', UNAVAILABLE: 'referência pública indisponível',
      INVALID_RESPONSE: 'resposta inválida ou incompleta'};
    if (value.last_error_code) notice.textContent = `A última consulta falhou: ${errors[value.last_error_code] || 'erro não identificado'} (${value.last_error_code}); a lista anterior foi preservada.`;
    else notice.textContent = '';
    document.dispatchEvent(new CustomEvent('raijin:aws-region-catalog-updated'));
  }
  async function load({force = false, signal = null} = {}) {
    if (busy && !force) return refreshPromise;
    if (!ensure()) return;
    const current = ++sequence;
    try { const read=()=>window.RaijinPanelReads?.catalogueRead
      ? window.RaijinPanelReads.catalogueRead('aws-region-reference',path,signal)
      : window.api(path,signal?{signal,readTimeoutMs:0}:{readTimeoutMs:0});
      const value=await (signal&&window.RaijinPanelReads?.retryTransient
        ?window.RaijinPanelReads.retryTransient(read,signal):read());
      if (!signal?.aborted && current === sequence) { render(value); return true; } }
    catch (_error) { if (!signal?.aborted && _error.name!=='AbortError' && current === sequence) notice.textContent = 'Não foi possível carregar o catálogo salvo.'; }
    return false;
  }
  async function refresh() {
    if (busy) return refreshPromise;
    busy = true; ++sequence; button.disabled = true; notice.textContent = 'Consultando regiões AWS…';
    refreshPromise = (async () => {
      try {
        render(await window.api(path + '/refresh', {method:'POST'}));
        notice.textContent = 'Catálogo de regiões atualizado.';
      } catch (error) {
        const loaded = await load({force:true});
        if (!loaded || error.status === 409 || !snapshot?.last_error_code)
          notice.textContent = error.message || 'Não foi possível consultar as regiões AWS; a última lista válida foi preservada.';
      } finally { busy = false; button.disabled = false; refreshPromise = null; }
    })();
    return refreshPromise;
  }
  window.RaijinAwsRegionCatalog = Object.freeze({load, get: () => snapshot});
})();
