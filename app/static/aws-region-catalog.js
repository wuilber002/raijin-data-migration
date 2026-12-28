(() => {
  'use strict';
  const path = '/api/aws-connections/region-catalog';
  let root, list, summary, notice, button, snapshot = null, busy = false, refreshPromise = null, sequence = 0;
  let title, intro, noticeKey = '';
  const copy = (key, fallback, values = {}) => window.t?.('awsRegionCatalog.' + key, values)
    ?? fallback.replace(/{{(\w+)}}/g, (_, name) => values[name]);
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
    title = element('h3'); title.id = 'aws-region-catalog-title';
    intro = element('p', '', 'hint');
    button = element('button', '', 'secondary'); button.type = 'button';
    button.addEventListener('click', refresh);
    summary = element('p', '', 'hint');
    list = element('ul', undefined, 'aws-region-list');
    notice = element('p', '', 'aws-region-notice'); notice.setAttribute('role', 'status');
    root.append(title, intro, button, summary, list, notice);
    anchor.before(root);
    localize();
    return true;
  }
  function stamp(value) {
    if (!value) return copy('never', 'nunca');
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? copy('invalid', 'data indisponível') : date.toLocaleString(window.raijinLocale?.() || 'pt-BR');
  }
  function localize() {
    if (!root?.isConnected) return;
    title.textContent = copy('title', 'Regiões');
    intro.textContent = copy('intro', 'As regiões definem o bucket de controle do restore e os endpoints privados, quando utilizados. A lista pública não comprova habilitação na conta ou disponibilidade do S3.');
    button.textContent = copy('button', 'Consultar Regiões AWS');
    window.RaijinButtonTooltips?.set(button, {title:button.textContent, description:copy('hint','Atualiza a lista salva.')});
    list.setAttribute('aria-label', copy('label', 'Regiões consultadas'));
    if (!snapshot) summary.textContent = copy('empty', 'Catálogo ainda não consultado.');
    else {
      const count = Array.isArray(snapshot.regions) ? snapshot.regions.length : 0;
      const total = count === 1 ? copy('one', '1 região')
        : copy('many', '{{countText}} regiões', {countText:count.toLocaleString(window.raijinLocale?.() || 'pt-BR')});
      summary.textContent = copy('summary', '{{total}} · Última tentativa: {{attempt}} · Última consulta bem-sucedida: {{success}}', {
        total, attempt:stamp(snapshot.last_attempt_at), success:stamp(snapshot.last_success_at)
      });
    }
    renderNotice();
  }
  document.addEventListener?.('raijin:language-changed', localize);
  function renderNotice() {
    const messages = {
      read:'Não foi possível carregar o catálogo salvo.', refresh:'Consultando regiões AWS…',
      done:'Catálogo de regiões atualizado.', conflict:'O catálogo foi atualizado por outra consulta. Atualize a lista.',
      failed:'Não foi possível consultar as regiões AWS; a última lista válida foi preservada.'
    };
    if (noticeKey) { notice.textContent = copy(noticeKey, messages[noticeKey]); return; }
    const code = snapshot?.last_error_code;
    const errors = {TIMEOUT:'tempo de resposta esgotado', NETWORK:'falha de rede',
      ACCESS_DENIED:'acesso à referência pública negado', UNAVAILABLE:'referência pública indisponível',
      INVALID_RESPONSE:'resposta inválida ou incompleta'};
    const reason = Object.prototype.hasOwnProperty.call(errors, code)
      ? copy(code, errors[code]) : copy('unknown', 'erro não identificado');
    notice.textContent = code ? copy('error', 'A última consulta falhou: {{reason}} ({{code}}); a lista anterior foi preservada.', {reason,code}) : '';
  }
  function notify(key) { noticeKey = key; renderNotice(); }
  function render(value) {
    snapshot = value;
    noticeKey = '';
    const rows = Array.isArray(value.regions) ? value.regions : [];
    list.replaceChildren(...rows.map(row => element('li', `${row.code} — ${row.name}`)));
    list.hidden = rows.length === 0;
    localize();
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
    catch (_error) { if (!signal?.aborted && _error.name!=='AbortError' && current === sequence) notify('read'); }
    return false;
  }
  async function refresh() {
    if (busy) return refreshPromise;
    busy = true; ++sequence; button.disabled = true; notify('refresh');
    refreshPromise = (async () => {
      try {
        render(await window.api(path + '/refresh', {method:'POST'}));
        notify('done');
      } catch (error) {
        const loaded = await load({force:true});
        if (error.status === 409) notify('conflict');
        else if (!loaded || !snapshot?.last_error_code) notify('failed');
      } finally { busy = false; button.disabled = false; refreshPromise = null; }
    })();
    return refreshPromise;
  }
  window.RaijinAwsRegionCatalog = Object.freeze({load, get: () => snapshot});
})();
