/* Copy-only recovery: on demand, bounded pages, selection and explicit consent. */
(() => {
  'use strict';
  const content = document.querySelector('#copy-retry-content');
  let waveId, cursor = 0, serial = 0, pending = false, read = null, displayedKey = null, bulkStop = false, bulkRead = null;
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
        const statusCell = node('td', row.blocked_reason || 'Elegível · ');
        if (!row.blocked_reason) {
          if (row.storage_class && window.raijinStorageTierIcon)
            statusCell.insertAdjacentHTML('beforeend', window.raijinStorageTierIcon(row.storage_class, {bytes:row.size_bytes}));
          else statusCell.append(row.storage_class || '—');
          statusCell.append(` · falhas 401 no ciclo: ${row.oci_401_failures || 0}`);
        }
        cell.append(input); tr.append(cell, node('td', `#${row.queue_item_id} / #${row.object_id}`), node('td', bytes(row.size_bytes)),
          statusCell);
        body.append(tr);
      }
      if (rows.length) content.append(table);
      const label = node('label', undefined, 'copy-retry-confirmation'), confirmed = node('input');
      confirmed.type = 'checkbox'; label.append(confirmed, node('span', 'Corrigi a causa e autorizo a retentativa de cópia escolhida.'));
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
      const bulk = button('Desbloquear todos os elegíveis', async () => {
        if (pending || !confirmed.checked) return;
        pending = true; sync();
        const approved = await ask(`Desbloquear todos os itens de cópia elegíveis da wave #${currentWave}?\n\nA operação percorre a wave em lotes de até ${data.page_size} itens, até o maior ID bloqueado no início. A elegibilidade é verificada em cada lote; novos IDs maiores ficam para outra execução. Entregas e pausas são preservadas e nenhum restore é solicitado. Itens inelegíveis serão ignorados. Pode gerar chamadas e custos de transferência. Fechar ou interromper para após o lote em andamento.`,
          {confirmLabel:'Confirmar todos',danger:true});
        if (!approved || document.querySelector('#copy-retry-modal').classList.contains('hidden')) { pending=false;sync();return; }
        bulkStop=false; bulkRead=new AbortController();
        content.querySelectorAll('input,button').forEach(item=>{item.disabled=true});
        const stop=button('Interromper após o lote atual',()=>{bulkStop=true;bulkRead.abort();stop.disabled=true;status.textContent='Interrupção solicitada; aguardando o lote em andamento.'});
        content.append(stop);
        let after=0, upper=null, requeued=0, skipped=0, batches=0;
        try {
          do {
            if(bulkStop)break;
            status.textContent=`Consultando lote ${batches+1} · ${requeued} desbloqueado(s), ${skipped} ignorado(s)…`;
            const suffix=upper===null?'':`&until_id=${upper}`;
            const page=await RaijinPanelReads.fetchLong(`/api/waves/${currentWave}/copy-retry-preview?after_id=${after}${suffix}`,
              {signal:bulkRead.signal,managedRead:true});
            if(bulkStop)break;
            if(!page || !Array.isArray(page.items) || !Number.isSafeInteger(page.upper_bound_id) || page.upper_bound_id<0
                || page.items.length>100 || (upper!==null && page.upper_bound_id!==upper))throw Error('Prévia de lote incompatível.');
            if(upper===null)upper=page.upper_bound_id;
            const eligible=page.items.filter(item=>item.eligible);
            skipped+=page.items.length-eligible.length;
            if(eligible.length){
              status.textContent=`Desbloqueando lote ${batches+1} · ${requeued} já confirmado(s)…`;
              const result=await api(`/api/waves/${currentWave}/retry-copy`,{method:'POST',headers:{'content-type':'application/json'},
                body:JSON.stringify({confirmed:true,items:eligible.map(item=>({queue_item_id:item.queue_item_id,fingerprint:item.fingerprint}))})});
              if(!Number.isSafeInteger(result.requeued)||result.requeued!==eligible.length)throw Error('Resultado do lote incompatível; confira a fila antes de repetir.');
              requeued+=result.requeued;
            }
            batches++;
            if(page.next_after_id===null)break;
            if(!Number.isSafeInteger(page.next_after_id)||page.next_after_id<=after||page.next_after_id>upper)throw Error('Cursor do lote incompatível.');
            after=page.next_after_id;
            await new Promise(resolve=>setTimeout(resolve,100));
          } while(!bulkStop);
          message(`${bulkStop?'Interrompido':'Concluído'}: ${requeued} item(ns) desbloqueado(s), ${skipped} inelegível(is) ignorado(s), em ${batches} lote(s). Nenhum restore foi solicitado; pausas e drenagens foram preservadas.`);
        } catch(error) {
          if(bulkStop && error.name==='AbortError')
            message(`Interrompido: ${requeued} item(ns) desbloqueado(s), ${skipped} inelegível(is) ignorado(s), em ${batches} lote(s). Nenhum restore foi solicitado; pausas e drenagens foram preservadas.`);
          else message(`Operação interrompida após ${requeued} item(ns) confirmados e ${skipped} ignorados: ${error.message}. O último lote pode ter sido aplicado se a resposta foi perdida; atualize a prévia antes de repetir.`);
        } finally {
          bulkRead=null;pending=false;content.append(button('Atualizar prévia',()=>load(0)));
        }
      });
      function sync() { submit.disabled = pending || !confirmed.checked || !selected.size; bulk.disabled=pending||!confirmed.checked; }
      sync(); content.append(submit,bulk);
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
    if (modal.classList.contains('hidden')) { if(read){++serial;read.controller.abort();read=null;} if(pending&&bulkRead){bulkStop=true;bulkRead.abort();} }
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
