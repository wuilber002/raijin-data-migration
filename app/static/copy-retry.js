/* Copy-only recovery: on demand, bounded pages, selection and explicit consent. */
(() => {
  'use strict';
  const content = document.querySelector('#copy-retry-content');
  let waveId, cursor = 0, serial = 0, pending = false, read = null, displayedKey = null;
  const node = (tag, text, cls) => {
    const item = document.createElement(tag);
    if (text !== undefined) item.textContent = text;
    if (cls) item.className = cls;
    return item;
  };
  const message = text => {displayedKey=null;content.replaceChildren(node('p', text))};
  const button = (text, action) => {
    const item = node('button', text, 'secondary');
    item.type = 'button'; item.onclick = action;
    return item;
  };
  async function load(after = 0) {
    if (pending) return;
    const key = `${waveId}:${after}`;
    if (read?.key === key) return;
    read?.controller.abort();
    cursor = after;
    const request = ++serial, currentWave = waveId;
    const controller = new AbortController();
    read = {key, controller};
    const retained=displayedKey===key;
    let progress=null;
    if(retained){
      content.querySelector('[data-copy-preview-progress]')?.remove();
      content.querySelectorAll('input,button').forEach(item=>{item.disabled=true});
      progress=node('p','Atualizando prévia; os dados anteriores permanecem visíveis.','hint');
      progress.dataset.copyPreviewProgress='';progress.setAttribute('role','status');content.prepend(progress);
    }else message('Carregando prévia local…');
    const warn = text => { if (request === serial && !controller.signal.aborted) {
      if(retained)progress.textContent=text;else message(text);
    } };
    const slow = setTimeout(() => warn('A prévia está demorando mais que o habitual. Os dados serão exibidos quando disponíveis.'), 120000);
    const waiting = setTimeout(() => warn('A prévia continua pendente. Os dados serão exibidos quando disponíveis.'), 300000);
    try {
      const modal=document.querySelector('#copy-retry-modal'),visible=()=>!modal.classList.contains('hidden');
      const preview=()=>RaijinPanelReads.fetchLong(`/api/waves/${currentWave}/copy-retry-preview?after_id=${after}`,
        {signal:controller.signal,managedRead:true,visible,visibilityTarget:modal});
      const data=RaijinPanelReads.retryTransient
        ?await RaijinPanelReads.retryTransient(preview,controller.signal,{visible,visibilityTarget:modal}):await preview();
      if (request !== serial || controller.signal.aborted || document.querySelector('#copy-retry-modal').classList.contains('hidden')) return;
      const rows = data.items || [], selected = new Set();
      content.replaceChildren(node('p', `Wave #${currentWave} · até ${data.page_size} itens bloqueados por página.`));
      content.append(node('p', 'Desbloqueia apenas a cópia dos itens selecionados. Não solicita restore, não repete arquivos entregues e não remove pausas ou drenagens. Confirme a correção da causa; esta prévia não testa as credenciais no OCI.', 'warning'));
      content.append(node('p', 'OCI 401: até 3 retentativas automáticas após 1, 5 e 15 minutos. Persistindo a falha, o item é bloqueado. O desbloqueio inicia um novo ciclo limitado. Erros 403 e de integridade não recebem essa retentativa automática.', 'hint'));
      if (!rows.length) content.append(node('p', 'Nenhum item de cópia bloqueado nesta página. Itens já agendados/em execução não precisam de desbloqueio.'));
      const table = node('table'), header = node('thead'), heading = node('tr'), body = node('tbody');
      for (const title of ['Selecionar', 'Fila / objeto', 'Tamanho', 'Situação']) heading.append(node('th', title));
      header.append(heading); table.append(header, body);
      for (const row of rows) {
        const tr = node('tr'), cell = node('td'), input = node('input');
        input.type = 'checkbox'; input.disabled = !row.eligible;
        input.setAttribute('aria-label', `Selecionar item de fila ${row.queue_item_id}`);
        input.onchange = () => { if (input.checked) selected.add(row.queue_item_id); else selected.delete(row.queue_item_id); sync(); };
        cell.append(input); tr.append(cell, node('td', `#${row.queue_item_id} / #${row.object_id}`), node('td', bytes(row.size_bytes)),
          node('td', row.blocked_reason || `Elegível · ${row.storage_class || '—'} · falhas 401 no ciclo: ${row.oci_401_failures || 0}`));
        body.append(tr);
      }
      if (rows.length) content.append(table);
      const label = node('label', undefined, 'copy-retry-confirmation'), confirmed = node('input');
      confirmed.type = 'checkbox'; label.append(confirmed, node('span', 'Corrigi a causa e autorizo retentar somente os itens selecionados.'));
      confirmed.onchange = () => sync(); content.append(label);
      const status = node('p', '', 'hint'); status.setAttribute('role', 'status'); content.append(status);
      const submit = button('Desbloquear e retentar cópia', async () => {
        if (pending || !confirmed.checked || !selected.size) return;
        pending = true; sync();
        content.querySelectorAll('input,button').forEach(item => { item.disabled = true; });
        status.textContent = 'Validando seleção e desbloqueando…';
        try {
          const result = await api(`/api/waves/${currentWave}/retry-copy`, {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify({confirmed:true,
            items:rows.filter(row => selected.has(row.queue_item_id)).map(row => ({queue_item_id:row.queue_item_id, fingerprint:row.fingerprint}))})});
          message(`${result.requeued} item(ns) devolvido(s) à fila de cópia. Nenhum restore solicitado. O processamento respeitará as pausas, drenagens e prioridades existentes.`);
          content.append(button('Atualizar prévia', () => load(0)));
        } catch (error) {
          message(`Não foi possível confirmar o desbloqueio: ${error.message}. Atualize a prévia e confira os itens antes de tentar novamente.`);
          content.append(button('Atualizar prévia', () => load(cursor)));
        } finally { pending = false; }
      });
      function sync() { submit.disabled = pending || !confirmed.checked || !selected.size; }
      sync(); content.append(submit);
      if (after) content.append(button('Voltar ao início', () => load(0)));
      if (data.next_after_id) content.append(button('Próxima página', () => load(data.next_after_id)));
      displayedKey=key;
    } catch (error) {
      if (request !== serial || controller.signal.aborted) return;
      if(retained){
        progress.className='warning';progress.textContent=`Não foi possível atualizar a prévia: ${error.message}. Dados anteriores preservados; atualize antes de agir.`;
        progress.append(' ',button('Tentar novamente', () => load(after)));
      }else{
        message(`Não foi possível carregar a prévia: ${error.message}`);
        content.append(button('Tentar novamente', () => load(after)));
      }
    } finally { clearTimeout(slow); clearTimeout(waiting); if (read?.controller === controller) read = null; }
  }
  window.openCopyRetry = async id => {
    if (pending) return;
    waveId = Number(id); openModal('#copy-retry-modal'); await load(0);
  };
  const modal = document.querySelector('#copy-retry-modal');
  new MutationObserver(() => {
    if (modal.classList.contains('hidden') && read) { ++serial; read.controller.abort(); read = null; }
  }).observe(modal, {attributes:true, attributeFilter:['class']});
  const previousReport = report;
  report = async function(id) {
    const data = await previousReport(id), target = document.querySelector('#wave-report-content');
    if (target && !target.querySelector('.copy-retry-entry')) {
      const entry = button('Retentar cópia com falha (sem novo restore)', () => window.openCopyRetry(id));
      entry.classList.add('copy-retry-entry'); target.prepend(entry);
    }
    return data;
  };
})();
