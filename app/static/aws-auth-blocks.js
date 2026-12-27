/* Explicit STS authentication recovery. GET never validates or unlocks. */
(() => {
  let connectionId = 0, sequence = 0, readController = null, renderedConnection = 0;
  const modal = document.createElement('div');
  modal.id = 'aws-auth-blocks-modal';
  modal.className = 'modal hidden';
  modal.setAttribute('role', 'dialog');
  modal.setAttribute('aria-modal', 'true');
  modal.setAttribute('aria-labelledby', 'aws-auth-blocks-title');
  modal.innerHTML = `<div class="modal-panel wide" style="max-height:calc(100vh - 2rem);overflow:auto">
    <div class="modal-header"><h2 id="aws-auth-blocks-title" data-auth-label="Bloqueios de autenticação AWS"></h2>
      <button type="button" class="secondary" data-auth-close data-auth-label="Fechar"></button></div>
    <p class="warning" data-auth-label="awsAuth.warning"></p>
    <p class="hint" data-auth-label="awsAuth.scope"></p>
    <section class="card"><h3 data-auth-label="awsAuth.identity"></h3>
      <p class="hint" data-auth-label="awsAuth.hint"></p>
      <button type="button" data-auth-identity data-auth-label="awsAuth.test"></button>
      <p data-auth-identity-result role="status" aria-live="polite"></p>
    </section>
    <p id="aws-auth-blocks-message" role="status" aria-live="polite"></p>
    <div id="aws-auth-blocks-content"></div>
    <button type="button" class="secondary" data-auth-refresh data-auth-label="awsAuth.refresh"></button>
  </div>`;
  document.body.appendChild(modal);
  const content = modal.querySelector('#aws-auth-blocks-content');
  const message = modal.querySelector('#aws-auth-blocks-message');
  const tr = (key, values) => window.t('awsAuth.' + key, values);
  // Update only text nodes. Never rebuild consent controls or repeat a request on a locale change.
  const labels = new Map();
  function bind(node, read) {
    window.raijinExplicitLocale(node);
    labels.set(node, read);
    node.textContent = read();
  }
  function localize() {
    for (const [node, read] of labels) node.textContent = read();
  }
  function clearPreview() {
    for (const node of labels.keys()) if (content.contains(node)) labels.delete(node);
    content.replaceChildren();
  }
  modal.querySelectorAll('[data-auth-label]').forEach(node => bind(node, () => window.t(node.dataset.authLabel)));
  document.addEventListener('raijin:language-changed', localize);
  window.raijinI18nReady.then(localize);

  function detail(error) {
    const prefix = 'Validação falhou; bloqueio mantido: ';
    return error.message.startsWith(prefix) ? tr('blocked', {reason:error.message.slice(prefix.length)})
      : window.t(error.message, {defaultValue:error.message});
  }
  function failureReason(code) {
    return ['SECRET_ACCOUNT_MISMATCH','SECRET_UNAVAILABLE','IDENTITY_CHECK_FAILED'].includes(code)
      ? tr(code) : code || tr('unknown');
  }
  function identitySummary(result) {
    const entries = (result.regions || []).map(row => {
      const key = {VALID:'valid', ACCOUNT_MISMATCH:'mismatch', NOT_TESTED:'timeout'}[row.status] || 'failed';
      const lines = [tr(key, {region:row.region, reason:failureReason(row.reason)})];
      if (row.aws_message !== undefined)
        lines.push(tr(row.aws_message_truncated ? 'truncated' : 'message', {message:row.aws_message}));
      if (row.aws_request_id) lines.push(tr('request', {id:row.aws_request_id}));
      return lines.join('\n');
    });
    return entries.length ? entries.join('\n\n') : tr('failure', {
      reason:result.reason ? failureReason(result.reason) : tr('unconfirmed')
    });
  }
  const close = () => { sequence++; readController?.abort();readController=null;closeModal('#aws-auth-blocks-modal'); };
  new MutationObserver(()=>{if(modal.classList.contains('hidden')&&readController){
    sequence++;readController.abort();readController=null;
  }}).observe(modal,{attributes:true,attributeFilter:['class']});
  modal.querySelector('[data-auth-close]').onclick = close;
  modal.onclick = event => { if (event.target === modal) close(); };
  modal.querySelector('[data-auth-refresh]').onclick = () => window.openAwsAuthBlocks(connectionId);
  const identityButton = modal.querySelector('[data-auth-identity]');
  const identityResult = modal.querySelector('[data-auth-identity-result]');
  identityButton.onclick = async () => {
    const ticket = sequence, selected = connectionId;
    identityButton.disabled = true;
    bind(identityResult, () => tr('checking'));
    try {
      const result = await api(`/api/aws-connections/${selected}/test-identity`, {method:'POST'});
      if (ticket !== sequence) return;
      identityResult.style.whiteSpace = 'pre-wrap';
      bind(identityResult, () => identitySummary(result));
    } catch (error) {
      if (ticket === sequence) bind(identityResult, () => tr('testError', {detail:detail(error)}));
    } finally { identityButton.disabled = false; }
  };

  window.openAwsAuthBlocks = async id => {
    readController?.abort();const controller=new AbortController();readController=controller;
    connectionId = Number(id);
    const ticket = ++sequence;
    bind(identityResult, () => '');
    bind(message, () => tr('loading'));
    if(renderedConnection!==connectionId)clearPreview();
    else content.querySelectorAll('input,button').forEach(control=>{control.disabled=true});
    openModal('#aws-auth-blocks-modal');
    const done=window.RaijinPanelReads?.progress?.(content,controller.signal)||(()=>{});
    try {
      const path=`/api/aws-connections/${connectionId}/auth-blocks`;
      const result = window.RaijinPanelReads?.fetchLong
        ?await window.RaijinPanelReads.fetchLong(path,{signal:controller.signal,managedRead:true,
          visible:()=>!modal.classList.contains('hidden'),visibilityTarget:modal})
        :await api(path,{signal:controller.signal,readTimeoutMs:0});
      if (ticket !== sequence || controller.signal.aborted) return;
      clearPreview();renderedConnection=connectionId;
      bind(message, () => result.items.length ? '' : tr('empty'));
      for (const row of result.items) {
        const section = document.createElement('section'); section.className = 'card';
        const sources = row.sources.map(source => `#${source.id} ${source.name}`).join(', ');
        const lastFailure = new Date(row.last_failure_at);
        section.innerHTML = `<h3></h3>
          <p data-auth-sources></p>
          <p class="hint"></p>
          <label style="display:flex!important;flex-direction:row!important;justify-content:flex-start!important;align-items:center!important;gap:.6rem;margin:1rem 0">
            <input type="checkbox" style="width:16px!important;flex:0 0 16px;margin:0">
            <span></span></label>
          <button type="button" data-auth-unlock disabled></button>`;
        const checkbox = section.querySelector('input'), button = section.querySelector('[data-auth-unlock]');
        section.querySelector('h3').textContent = `${row.aws_region} · ${row.error_code}`;
        bind(section.querySelector('[data-auth-sources]'), () => sources
          ? tr('sources', {sources:sources + (row.source_count > row.sources.length ? ' …' : '')}) : tr('noSources'));
        bind(section.querySelector('.hint'), () => tr('incident', {
          total:fmt(row.failure_count), operation:row.operation,
          date:row.last_failure_at && Number.isFinite(lastFailure.getTime()) ? lastFailure.toLocaleString(window.raijinLocale()) : '—'
        }));
        bind(section.querySelector('label span'), () => tr('consent'));
        bind(button, () => tr('unlock'));
        checkbox.disabled = !row.source_id;
        checkbox.onchange = () => { button.disabled = !checkbox.checked || !row.source_id; };
        button.onclick = async () => {
          if (!checkbox.checked || ticket !== sequence) return;
          checkbox.disabled = button.disabled = true;
          modal.querySelector('[data-auth-refresh]').disabled = true;
          bind(message, () => tr('validating'));
          try {
            await api(`/api/aws-connections/${connectionId}/auth-blocks/${row.context_key}/validate-unlock`, {
              method:'POST', headers:{'Content-Type':'application/json'},
              body:JSON.stringify({confirmed:true, source_id:row.source_id, incident_id:row.incident_id})
            });
            say(tr('cleared'));
            await loadAwsConnections();
            if (ticket === sequence) await window.openAwsAuthBlocks(connectionId);
          } catch (error) {
            if (ticket === sequence) {
              bind(message, () => tr('unlockError', {detail:detail(error)}));
              checkbox.checked = false; // A fresh preview/incident is required.
            }
          } finally { modal.querySelector('[data-auth-refresh]').disabled = false; }
        };
        content.appendChild(section);
      }
      if (result.more) {
        const note = document.createElement('p'); bind(note, () => tr('more'));
        content.appendChild(note);
      }
    } catch (error) {
      if (ticket === sequence && !controller.signal.aborted)
        bind(message, () => tr('previewError', {detail:detail(error)}));
    }
    finally {done();if(readController===controller)readController=null;}
  };
})();
