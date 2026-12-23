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
  const translate = (key, values = {}) => window.t('migrationCopyRetry.' + key,
    Object.fromEntries(Object.entries(values).map(([name, value]) => [name,
      typeof value === 'number' ? value.toLocaleString(window.raijinLocale?.() || 'pt-BR') : value])));
  const translations = new Map();
  const bind = (target, render) => { translations.set(target, render);render(); };
  const prune = () => { for (const target of translations.keys()) if (!target.isConnected) translations.delete(target); };
  const setText = (target, key, values) => bind(target, () => {
    const value=translate(key, values);
    if(target.textContent!==value)target.textContent=value;
  });
  const localized = (tag, key, values, cls) => {
    const target=node(tag, undefined, cls);setText(target,key,values);return target;
  };
  const message = (key, values) => {
    displayedKey=null;content.replaceChildren(localized('p', key, values));prune();
  };
  const button = (key, action) => {
    const item = localized('button', key, undefined, 'secondary');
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
      progress=localized('p','refreshing',undefined,'hint');
      progress.dataset.copyPreviewProgress='';progress.setAttribute('role','status');content.prepend(progress);
    }else message('loading');
    const warn = text => { if (request === serial && !controller.signal.aborted) {
      if(retained)setText(progress,text);else message(text);
    } };
    const slow = setTimeout(() => warn('slow'), 120000);
    const waiting = setTimeout(() => warn('waiting'), 300000);
    try {
      const modal=document.querySelector('#copy-retry-modal'),visible=()=>!modal.classList.contains('hidden');
      const preview=()=>RaijinPanelReads.fetchLong(`/api/waves/${currentWave}/copy-retry-preview?after_id=${after}`,
        {signal:controller.signal,managedRead:true,visible,visibilityTarget:modal});
      const data=RaijinPanelReads.retryTransient
        ?await RaijinPanelReads.retryTransient(preview,controller.signal,{visible,visibilityTarget:modal}):await preview();
      if (request !== serial || controller.signal.aborted || document.querySelector('#copy-retry-modal').classList.contains('hidden')) return;
      const rows = data.items || [], selected = new Set();
      content.replaceChildren(localized('p','page',{wave:String(currentWave),limit:data.page_size}));
      content.append(localized('p','scope',undefined,'warning'));
      content.append(localized('p','policy',undefined,'hint'));
      if (!rows.length) content.append(localized('p','empty'));
      const table = node('table'), header = node('thead'), heading = node('tr'), body = node('tbody');
      for (const key of ['select','queueObject','size','state']) heading.append(localized('th',key));
      header.append(heading); table.append(header, body);
      for (const row of rows) {
        const tr = node('tr'), cell = node('td'), input = node('input');
        input.type = 'checkbox'; input.disabled = !row.eligible;
        bind(input,()=>input.setAttribute('aria-label',translate('row',{id:String(row.queue_item_id)})));
        input.onchange = () => { if (input.checked) selected.add(row.queue_item_id); else selected.delete(row.queue_item_id); sync(); };
        const statusCell = node('td');
        if (row.blocked_reason) bind(statusCell,()=>statusCell.textContent=window.uiText?.(row.blocked_reason)||row.blocked_reason);
        else {
          statusCell.append(localized('span','eligible'),' · ');
          if (row.storage_class && window.raijinStorageTierIcon)
            statusCell.insertAdjacentHTML('beforeend', window.raijinStorageTierIcon(row.storage_class, {bytes:row.size_bytes}));
          else statusCell.append(row.storage_class || '—');
          statusCell.append(' · ',localized('span','authFailures',{count:row.oci_401_failures || 0}));
        }
        cell.append(input); const size=node('td');bind(size,()=>size.textContent=bytes(row.size_bytes));
        tr.append(cell, node('td', `#${row.queue_item_id} / #${row.object_id}`), size, statusCell);
        body.append(tr);
      }
      if (rows.length) content.append(table);
      const label = node('label', undefined, 'copy-retry-confirmation'), confirmed = node('input');
      confirmed.type = 'checkbox'; label.append(confirmed, localized('span','consent'));
      confirmed.onchange = () => sync(); content.append(label);
      const status = node('p', '', 'hint'); status.setAttribute('role', 'status'); content.append(status);
      const submit = button('submit', async () => {
        if (pending || !confirmed.checked || !selected.size) return;
        pending = true; sync();
        content.querySelectorAll('input,button').forEach(item => { item.disabled = true; });
        setText(status,'submitting');
        try {
          const result = await api(`/api/waves/${currentWave}/retry-copy`, {method:'POST', headers:{'content-type':'application/json'}, body:JSON.stringify({confirmed:true,
            items:rows.filter(row => selected.has(row.queue_item_id)).map(row => ({queue_item_id:row.queue_item_id, fingerprint:row.fingerprint}))})});
          message('success',{count:result.requeued});
          content.append(button('refresh', () => load(0)));
        } catch (error) {
          message('submitError',{details:error.message});
          content.append(button('refresh', () => load(cursor)));
        } finally { pending = false; }
      });
      const bulk = button('bulk', async () => {
        if (pending || !confirmed.checked) return;
        pending = true; sync();
        const confirmationValues={wave:String(currentWave),limit:data.page_size};
        let copy=translate('bulkConsent',confirmationValues);
        const localizeConfirmation=()=>{
          const detail=document.querySelector('#confirm-modal-message'),action=document.querySelector('#confirm-modal-submit');
          if(detail?.textContent!==copy||!action)return;
          copy=translate('bulkConsent',confirmationValues);
          detail.textContent=copy;action.textContent=translate('bulkConfirm');
        };
        document.addEventListener('raijin:language-changed',localizeConfirmation);
        let approved;
        try{approved=await ask(copy,{confirmLabel:translate('bulkConfirm'),danger:true});}
        finally{document.removeEventListener('raijin:language-changed',localizeConfirmation);}
        if (!approved || document.querySelector('#copy-retry-modal').classList.contains('hidden')) { pending=false;sync();return; }
        bulkStop=false; bulkRead=new AbortController();
        content.querySelectorAll('input,button').forEach(item=>{item.disabled=true});
        const stop=button('stop',()=>{bulkStop=true;bulkRead.abort();stop.disabled=true;setText(status,'stopping')});
        content.append(stop);
        let after=0, upper=null, requeued=0, skipped=0, batches=0;
        try {
          do {
            if(bulkStop)break;
            setText(status,'readingBatch',{batch:batches+1,requeued,skipped});
            const suffix=upper===null?'':`&until_id=${upper}`;
            const page=await RaijinPanelReads.fetchLong(`/api/waves/${currentWave}/copy-retry-preview?after_id=${after}${suffix}`,
              {signal:bulkRead.signal,managedRead:true});
            if(bulkStop)break;
            if(!page || !Array.isArray(page.items) || !Number.isSafeInteger(page.upper_bound_id) || page.upper_bound_id<0
                || page.items.length>100 || (upper!==null && page.upper_bound_id!==upper))throw Error(translate('invalidPreview'));
            if(upper===null)upper=page.upper_bound_id;
            const eligible=page.items.filter(item=>item.eligible);
            skipped+=page.items.length-eligible.length;
            if(eligible.length){
              setText(status,'submittingBatch',{batch:batches+1,requeued});
              const result=await api(`/api/waves/${currentWave}/retry-copy`,{method:'POST',headers:{'content-type':'application/json'},
                body:JSON.stringify({confirmed:true,items:eligible.map(item=>({queue_item_id:item.queue_item_id,fingerprint:item.fingerprint}))})});
              if(!Number.isSafeInteger(result.requeued)||result.requeued!==eligible.length)throw Error(translate('invalidResult'));
              requeued+=result.requeued;
            }
            batches++;
            if(page.next_after_id===null)break;
            if(!Number.isSafeInteger(page.next_after_id)||page.next_after_id<=after||page.next_after_id>upper)throw Error(translate('invalidCursor'));
            after=page.next_after_id;
            await new Promise(resolve=>setTimeout(resolve,100));
          } while(!bulkStop);
          message(bulkStop?'bulkStopped':'bulkComplete',{requeued,skipped,batches});
        } catch(error) {
          if(bulkStop && error.name==='AbortError')
            message('bulkStopped',{requeued,skipped,batches});
          else message('bulkError',{requeued,skipped,details:error.message});
        } finally {
          bulkRead=null;pending=false;content.append(button('refresh',()=>load(0)));
        }
      });
      function sync() { submit.disabled = pending || !confirmed.checked || !selected.size; bulk.disabled=pending||!confirmed.checked; }
      sync(); content.append(submit,bulk);
      if (after) content.append(button('first', () => load(0)));
      if (data.next_after_id) content.append(button('next', () => load(data.next_after_id)));
      displayedKey=key;prune();
    } catch (error) {
      if (request !== serial || controller.signal.aborted) return;
      if(retained){
        translations.delete(progress);
        progress.className='warning';progress.replaceChildren(localized('span','refreshError',{details:error.message}));prune();
        progress.append(' ',button('retry', () => load(after)));
      }else{
        message('loadError',{details:error.message});
        content.append(button('retry', () => load(after)));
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
  document.addEventListener('raijin:language-changed',()=>{
    prune();for(const render of translations.values())render();
  });
  const previousReport = report;
  report = async function(id) {
    const data = await previousReport(id), target = document.querySelector('#wave-report-content');
    if (target && !target.querySelector('.copy-retry-entry')) {
      const entry = button('entry', () => window.openCopyRetry(id));
      entry.classList.add('copy-retry-entry'); target.prepend(entry);prune();
    }
    return data;
  };
})();
