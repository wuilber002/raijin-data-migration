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
    <div class="modal-header"><h2 id="aws-auth-blocks-title">Bloqueios de autenticação AWS</h2>
      <button type="button" class="secondary" data-auth-close>Fechar</button></div>
    <p class="warning">InvalidClientTokenId interrompe novos despachos somente no contexto AWS afetado.
      Corrija as credenciais no Secret OCI/configuração antes de validar. Outros contextos continuam operando.</p>
    <p class="hint">A validação usa o mesmo Secret, role, região e perfil STS efetivo do worker:
      AssumeRole e GetCallerIdentity, confirmando a conta esperada. Não testa permissões de todos os buckets.
      Não solicita novo restore, não repete arquivos entregues e não remove pausas ou drenagens.</p>
    <section class="card"><h3>Testar identidade da conexão</h3>
      <p class="hint">Consulta STS GetCallerIdentity nas regiões ativas e confere a conta. Não testa a role nem permissões dos buckets e não desbloqueia incidentes.</p>
      <button type="button" data-auth-identity>Testar autenticação</button>
      <p data-auth-identity-result role="status" aria-live="polite"></p>
    </section>
    <p id="aws-auth-blocks-message" role="status" aria-live="polite"></p>
    <div id="aws-auth-blocks-content"></div>
    <button type="button" class="secondary" data-auth-refresh>Atualizar prévia</button>
  </div>`;
  document.body.appendChild(modal);
  const content = modal.querySelector('#aws-auth-blocks-content');
  const message = modal.querySelector('#aws-auth-blocks-message');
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
    identityResult.textContent = 'Consultando identidade AWS…';
    try {
      const result = await api(`/api/aws-connections/${selected}/test-identity`, {method:'POST'});
      if (ticket !== sequence) return;
      const entries = (result.regions || []).map(row => {
        let text = `${row.region}: ${row.status === 'VALID' ? 'identidade confirmada' : row.status === 'ACCOUNT_MISMATCH' ? 'conta divergente' : row.status === 'NOT_TESTED' ? 'não testada (limite de tempo)' : `falhou (${row.reason || 'erro não identificado'})`}`;
        if (row.aws_message !== undefined) text += `\nMensagem AWS: ${row.aws_message}${row.aws_message_truncated ? ' [truncada]' : ''}`;
        if (row.aws_request_id) text += `\nRequest ID AWS: ${row.aws_request_id}`;
        return text;
      });
      identityResult.style.whiteSpace = 'pre-wrap';
      identityResult.textContent = entries.length ? entries.join('\n\n') : `Falha: ${result.reason || 'identidade não confirmada'}.`;
    } catch (error) {
      if (ticket === sequence) identityResult.textContent = `Não foi possível testar: ${error.message}`;
    } finally { identityButton.disabled = false; }
  };

  window.openAwsAuthBlocks = async id => {
    readController?.abort();const controller=new AbortController();readController=controller;
    connectionId = Number(id);
    const ticket = ++sequence;
    identityResult.textContent = '';
    message.textContent = 'Carregando bloqueios persistidos…';
    if(renderedConnection!==connectionId)content.replaceChildren();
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
      content.replaceChildren();renderedConnection=connectionId;
      message.textContent = result.items.length ? '' : 'Nenhum contexto de autenticação bloqueado nesta conexão.';
      for (const row of result.items) {
        const section = document.createElement('section'); section.className = 'card';
        const sources = row.sources.map(source => `#${source.id} ${escape(source.name)}`).join(', ');
        section.innerHTML = `<h3>${escape(row.aws_region)} · ${escape(row.error_code)}</h3>
          <p>Sources afetadas: ${sources || 'nenhuma source ativa no mesmo perfil'}${row.source_count>row.sources.length?' …':''}</p>
          <p class="hint">Falhas observadas neste incidente: ${fmt(row.failure_count)} · última: ${escape(row.last_failure_at)}
            · operação: ${escape(row.operation)}</p>
          <label style="display:flex!important;flex-direction:row!important;justify-content:flex-start!important;align-items:center!important;gap:.6rem;margin:1rem 0">
            <input type="checkbox" style="width:16px!important;flex:0 0 16px;margin:0">
            <span>Corrigi a causa e autorizo validar as credenciais e desbloquear este contexto.</span></label>
          <button type="button" data-auth-unlock disabled>Validar credenciais e desbloquear</button>`;
        const checkbox = section.querySelector('input'), button = section.querySelector('[data-auth-unlock]');
        checkbox.disabled = !row.source_id;
        checkbox.onchange = () => { button.disabled = !checkbox.checked || !row.source_id; };
        button.onclick = async () => {
          if (!checkbox.checked || ticket !== sequence) return;
          checkbox.disabled = button.disabled = true;
          modal.querySelector('[data-auth-refresh]').disabled = true;
          message.textContent = 'Validando com o mesmo contexto STS do worker…';
          try {
            await api(`/api/aws-connections/${connectionId}/auth-blocks/${row.context_key}/validate-unlock`, {
              method:'POST', headers:{'Content-Type':'application/json'},
              body:JSON.stringify({confirmed:true, source_id:row.source_id, incident_id:row.incident_id})
            });
            say('Autenticação AWS validada e contexto desbloqueado. Agendamentos, pausas e drenagens foram preservados.');
            await loadAwsConnections();
            if (ticket === sequence) await window.openAwsAuthBlocks(connectionId);
          } catch (error) {
            if (ticket === sequence) {
              message.textContent = `Não foi possível confirmar o desbloqueio: ${error.message}. Atualize a prévia antes de tentar novamente.`;
              checkbox.checked = false; // A fresh preview/incident is required.
            }
          } finally { modal.querySelector('[data-auth-refresh]').disabled = false; }
        };
        content.appendChild(section);
      }
      if (result.more) {
        const note = document.createElement('p'); note.textContent = 'Exibindo até 50 contextos. Atualize a prévia após tratar os exibidos.';
        content.appendChild(note);
      }
    } catch (error) { if (ticket === sequence && !controller.signal.aborted) message.textContent = `Prévia indisponível: ${error.message}`; }
    finally {done();if(readController===controller)readController=null;}
  };
})();
